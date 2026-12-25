"""Idempotent Kafka producer with acks=all."""

from __future__ import annotations

import asyncio
from functools import partial

from confluent_kafka import KafkaError, Message, Producer

from brokerbench.core.ledger import PublishStatus
from brokerbench.core.trial import KAFKA_BOOTSTRAP, Trial
from brokerbench.workload.publisher import DELIVERY_TIMEOUT_S, Publisher, PublishRecorder


def producer_settings(trial: Trial) -> dict[str, object]:
    cfg = trial.config
    return {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "none",
        "linger.ms": cfg.linger_ms,
        "message.max.bytes": 2_097_152,
        "queue.buffering.max.messages": 100_000,
        "delivery.timeout.ms": DELIVERY_TIMEOUT_S * 1000,
    }


class KafkaPublisher(Publisher):
    def __init__(self, recorder: PublishRecorder, trial: Trial) -> None:
        super().__init__(recorder)
        self._trial = trial
        self._producer = Producer(producer_settings(trial))

    async def open(self) -> None:
        self._producer.list_topics(self._trial.topic, timeout=10)

    def submit(self, seq: int, key: str, body: bytes, headers: dict[str, str]) -> None:
        self.recorder.sent(seq)
        self._producer.produce(
            self._trial.topic,
            value=body,
            key=key,
            headers=list(headers.items()),
            on_delivery=partial(self._delivered, seq),
        )

    def _delivered(self, seq: int, error: KafkaError | None, _message: Message) -> None:
        if error is None:
            status = PublishStatus.CONFIRMED
        elif error.code() == KafkaError._MSG_TIMED_OUT:
            status = PublishStatus.UNCERTAIN
        else:
            status = PublishStatus.REJECTED
        self.recorder.settled(seq, status)

    async def breathe(self, seconds: float) -> None:
        # poll() returns as soon as a confirmation is served, so confirm times stay accurate.
        self._producer.poll(seconds)
        await asyncio.sleep(0)

    async def close(self) -> None:
        self._producer.flush(DELIVERY_TIMEOUT_S)
