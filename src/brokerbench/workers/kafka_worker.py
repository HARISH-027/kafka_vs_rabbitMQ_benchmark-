"""One member of one service's consumer group."""

from __future__ import annotations

import heapq
import json
import time

from confluent_kafka import Consumer, KafkaError, Message, Producer, TopicPartition

from brokerbench.core.models import Service
from brokerbench.core.trial import KAFKA_BOOTSTRAP, Trial
from brokerbench.workers.engine import Delivery, HandlerEngine, Verdict
from brokerbench.workers.offsets import OffsetTracker

_IDLE_WAIT_S = 0.05


def to_delivery(message: Message, received: int) -> Delivery:
    headers: dict[str, bytes] = dict(message.headers() or [])  # type: ignore[arg-type]
    return Delivery(
        seq=int(headers["seq"].decode()),
        body=message.value() or b"",
        crc=int(headers["crc"].decode()),
        partition=message.partition() or 0,
        offset=message.offset() or 0,
        redelivered=False,
        received=received,
    )


class KafkaWorker:
    """Polls, runs up to `concurrency` handlers at once, and commits finished prefixes."""

    def __init__(self, trial: Trial, service: Service, worker: int) -> None:
        self._trial = trial
        self._engine = HandlerEngine(trial, service, worker)
        self._offsets = OffsetTracker()
        self._jobs: list[tuple[int, int, Delivery]] = []  # (finish_at, tie-break, delivery)
        self._counter = 0
        self._paused = False
        self._state_path = trial.dir / "state" / f"{service.label}-{worker}.json"
        self._dead_letter = trial.dead_letter(service)
        self._producer: Producer | None = None
        self._next_commit = 0.0
        self._consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "group.id": trial.subscription(service),
                "client.id": f"{service.label}-{worker}",
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
                "session.timeout.ms": 6000,
                "heartbeat.interval.ms": 1000,
                "fetch.wait.max.ms": 50,
                "fetch.message.max.bytes": 2_097_152,
                "queued.max.messages.kbytes": 32_768,
                "on_commit": self._on_commit,
            }
        )

    def run(self) -> None:
        self._consumer.subscribe(
            [self._trial.topic], on_assign=self._on_assign, on_revoke=self._on_revoke
        )
        while not self._engine.control.refresh().stop:
            self._apply_pause()
            for message in self._fetch():
                self._start(to_delivery(message, time.monotonic_ns()))
            self._finish_due()
            self._commit_if_due()
        self._commit(wait=True)
        self._consumer.close()
        self._engine.close()

    def _fetch(self) -> list[Message]:
        capacity = self._trial.config.concurrency - len(self._jobs)
        wait = _IDLE_WAIT_S
        if self._jobs:
            wait = min(wait, max(0.0, (self._jobs[0][0] - time.monotonic_ns()) / 1e9))
        if capacity <= 0:
            time.sleep(wait)
            return []
        first = self._consumer.poll(wait)
        if first is None:
            return []
        rest = self._consumer.consume(capacity - 1, 0) if capacity > 1 else []
        return [m for m in (first, *rest) if self._usable(m)]

    @staticmethod
    def _usable(message: Message) -> bool:
        error = message.error()
        if error is None:
            return True
        if error.fatal() or error.code() == KafkaError.TOPIC_AUTHORIZATION_FAILED:
            raise RuntimeError(str(error))
        return False  # transient; librdkafka reconnects by itself

    def _start(self, delivery: Delivery) -> None:
        self._offsets.start(delivery.partition, delivery.offset)
        self._schedule(self._engine.begin(delivery), delivery)

    def _schedule(self, finish_at: int, delivery: Delivery) -> None:
        self._counter += 1
        heapq.heappush(self._jobs, (finish_at, self._counter, delivery))

    def _finish_due(self) -> None:
        while self._jobs and self._jobs[0][0] <= time.monotonic_ns():
            _, _, delivery = heapq.heappop(self._jobs)
            if not delivery.started:  # a retry whose backoff has elapsed
                self._schedule(self._engine.begin(delivery), delivery)
                continue
            verdict = self._engine.finish(delivery)
            if verdict is Verdict.RETRY:
                delivery.started = 0
                backoff = int(self._trial.config.retry_backoff_ms * 1e6)
                self._schedule(time.monotonic_ns() + backoff, delivery)
                continue
            if verdict is Verdict.DEAD:
                self._send_to_dead_letter(delivery)
            self._offsets.finish(delivery.partition, delivery.offset)
        self._engine.flush()

    def _send_to_dead_letter(self, delivery: Delivery) -> None:
        if self._producer is None:
            self._producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
        self._producer.produce(
            self._dead_letter, value=delivery.body, headers={"seq": str(delivery.seq)}
        )
        self._producer.flush(10)

    def _commit_if_due(self) -> None:
        now = time.monotonic()
        if now >= self._next_commit:
            self._next_commit = now + self._trial.config.commit_interval_ms / 1000
            self._commit(wait=False)
            self._engine.flush_acks()

    def _commit(self, wait: bool) -> None:
        ready = self._offsets.take()
        if ready:
            offsets = [TopicPartition(self._trial.topic, p, o) for p, o in ready.items()]
            if wait:
                self._on_commit(None, self._consumer.commit(offsets=offsets, asynchronous=False))
            else:
                self._consumer.commit(offsets=offsets, asynchronous=True)

    def _on_commit(self, error: KafkaError | None, partitions: list[TopicPartition]) -> None:
        for part in partitions:
            if error is None and part.error is None:
                self._engine.acked(0, part.partition, part.offset)

    def _apply_pause(self) -> None:
        wanted = self._engine.control.is_paused(self._engine.service)
        if wanted == self._paused:
            return
        assignment = self._consumer.assignment()
        (self._consumer.pause if wanted else self._consumer.resume)(assignment)
        self._paused = wanted
        self._publish_state(assignment)

    def _on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        consumer.assign(partitions)
        if self._paused:
            consumer.pause(partitions)
        self._publish_state(partitions)

    def _on_revoke(self, _consumer: Consumer, partitions: list[TopicPartition]) -> None:
        self._commit(wait=True)
        for part in partitions:
            self._offsets.forget(part.partition)
        revoked = {p.partition for p in partitions}
        self._jobs = [job for job in self._jobs if job[2].partition not in revoked]
        heapq.heapify(self._jobs)
        self._publish_state([])

    def _publish_state(self, partitions: list[TopicPartition]) -> None:
        state = {
            "partitions": sorted(p.partition for p in partitions),
            "paused": self._paused,
            "changed_ns": time.monotonic_ns(),
        }
        self._state_path.write_text(json.dumps(state))
