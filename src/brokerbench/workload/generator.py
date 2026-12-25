"""One producer process: publishes its share of the shared schedule, open-loop.

Usage: python -m brokerbench.workload.generator TRIAL_ID PRODUCER_INDEX [--sink]
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import sys
import time
import zlib
from pathlib import Path

from brokerbench.core.control import Control, ControlReader
from brokerbench.core.ledger import PublishLog
from brokerbench.core.models import Broker
from brokerbench.core.payload import PayloadFactory
from brokerbench.core.trial import Trial
from brokerbench.workload.kafka_publisher import KafkaPublisher
from brokerbench.workload.publisher import Publisher, PublishRecorder, SinkPublisher
from brokerbench.workload.rabbit_publisher import RabbitPublisher

_MAX_WAIT_S = 0.02
_YIELD_EVERY = 16  # how often to serve confirmations while catching up


def make_publisher(trial: Trial, recorder: PublishRecorder, sink: bool) -> Publisher:
    if sink:
        return SinkPublisher(recorder)
    if trial.broker is Broker.KAFKA:
        return KafkaPublisher(recorder, trial)
    return RabbitPublisher(recorder, trial)


class Generator:
    def __init__(self, trial: Trial, index: int, sink: bool = False) -> None:
        cfg = trial.config
        self._trial = trial
        self._index = index
        self._log = PublishLog(trial.dir)
        self._publisher = make_publisher(trial, PublishRecorder(self._log), sink)
        self._payloads = PayloadFactory(cfg.seed, cfg.payload_bytes, cfg.events_per_order)
        self._control = ControlReader(trial.dir)
        self._fixture = hashlib.sha256()

    async def run(self) -> None:
        cfg = self._trial.config
        await self._publisher.open()
        self._mark("ready")
        if cfg.warmup_events:
            await self._phase("warmup", 0, cfg.warmup_events)
        self._mark("warm")
        self._fixture = hashlib.sha256()
        await self._phase("load", cfg.warmup_events, cfg.total_events)
        await self._publisher.close()
        self._mark("finished", {"fixture_sha256": self._fixture.hexdigest()})

    async def _phase(self, name: str, first: int, last: int) -> None:
        start = await self._phase_start(name)
        bound = self._trial.config.max_outstanding
        recorder = self._publisher.recorder
        for position, seq in enumerate(range(first + self._index, last, self._stride)):
            due = start + int(self._log.sched[seq])
            while (wait := due - time.monotonic_ns()) > 0 or recorder.in_flight >= bound:
                await self._publisher.breathe(min(max(wait / 1e9, 0.0005), _MAX_WAIT_S))
            if position % _YIELD_EVERY == 0:
                await self._publisher.breathe(0)
                if self._control.refresh().stop_publishing:
                    break
            self._publish(seq)
        await self._publisher.drain()

    @property
    def _stride(self) -> int:
        return self._trial.config.producers

    def _publish(self, seq: int) -> None:
        body = self._payloads.build(seq)
        self._fixture.update(body)
        order = self._payloads.order(seq)
        headers = {"event": order.event_id, "seq": str(seq), "crc": str(zlib.crc32(body))}
        self._publisher.submit(seq, order.order_id, body, headers)

    async def _phase_start(self, name: str) -> int:
        while True:
            control: Control = self._control.refresh()
            if control.stop_publishing or control.stop:
                raise SystemExit(0)
            if name in control.phase_start_ns:
                return control.phase_start_ns[name]
            await self._publisher.breathe(0.02)

    def _mark(self, state: str, extra: dict[str, str] | None = None) -> None:
        folder = self._trial.dir / "state"
        folder.mkdir(exist_ok=True)
        path: Path = folder / f"generator-{self._index}.{state}.json"
        path.write_text(json.dumps(extra or {}))


if __name__ == "__main__":
    trial_id, producer = sys.argv[1], int(sys.argv[2])
    asyncio.run(Generator(Trial.load(trial_id), producer, "--sink" in sys.argv).run())
