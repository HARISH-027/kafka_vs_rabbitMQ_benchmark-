"""Kafka administration, kept in a child process.

The Kafka client is native code. If it crashes it takes its whole process with it, so it is not
allowed to share one with the runner: a lost child is replaced and the call is made once more.
"""

from __future__ import annotations

import asyncio
import faulthandler
import logging
import time
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures.process import BrokenProcessPool
from multiprocessing import get_context
from typing import Any

from confluent_kafka import (
    Consumer,
    ConsumerGroupTopicPartitions,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.admin import (
    AdminClient,
    AlterConfigOpType,
    ConfigEntry,
    ConfigResource,
    NewTopic,
    OffsetSpec,
    ResourceType,
)

from brokerbench.core.models import SERVICES
from brokerbench.core.trial import KAFKA_BOOTSTRAP, Trial

DAY_MS = 86_400_000
SENTINEL = b"brokerbench-sentinel"
_REPLAY_TIMEOUT_S = 60
log = logging.getLogger(__name__)


class KafkaProcess:
    """Runs `KafkaCalls` methods for one trial in a child process."""

    def __init__(self, trial: Trial) -> None:
        self._trial = trial
        self._pool = self._new_pool()

    def _new_pool(self) -> ProcessPoolExecutor:
        return ProcessPoolExecutor(1, get_context("spawn"), _start_child, (self._trial,))

    async def run(self, method: str) -> Any:
        loop = asyncio.get_running_loop()
        pool = self._pool
        try:
            return await loop.run_in_executor(pool, _call, method)
        except BrokenProcessPool:
            log.error("The Kafka client process died during %r; starting a new one", method)
            if self._pool is pool:  # not yet replaced by another call
                self._pool = self._new_pool()
            return await loop.run_in_executor(self._pool, _call, method)

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)


_child: KafkaCalls


def _start_child(trial: Trial) -> None:
    global _child
    faulthandler.enable()  # a crash then prints where it happened
    _child = KafkaCalls(trial)


def _call(method: str) -> Any:
    return getattr(_child, method)()


class KafkaCalls:
    def __init__(self, trial: Trial) -> None:
        self._trial = trial
        self._topic = trial.topic
        self._partitions = range(trial.config.partitions)
        self._admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP, "log_level": 0})

    def responds(self) -> bool:
        try:
            return bool(self._admin.list_topics(timeout=2).brokers)
        except KafkaException:
            return False

    def create(self) -> None:
        settings = {
            "retention.ms": str(DAY_MS),
            "segment.bytes": str(64 * 1024 * 1024),
            "file.delete.delay.ms": "1000",
            "compression.type": "producer",
            "min.insync.replicas": "1",
        }
        topics = [NewTopic(self._topic, len(self._partitions), 1, config=settings)]
        topics += [NewTopic(self._trial.dead_letter(s), 1, 1) for s in SERVICES]
        for future in self._admin.create_topics(topics).values():
            try:
                future.result(20)
            except KafkaException as error:  # already there when a lost process is replaced
                if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise

    def _offsets(self, spec: OffsetSpec) -> dict[int, int]:
        wanted = {TopicPartition(self._topic, p): spec for p in self._partitions}
        futures = self._admin.list_offsets(wanted, request_timeout=3)
        return {tp.partition: future.result(3).offset for tp, future in futures.items()}

    def backlog(self) -> dict[str, Any]:
        start, end = self._offsets(OffsetSpec.earliest()), self._offsets(OffsetSpec.latest())
        committed: dict[str, dict[int, int]] = {}
        for service in SERVICES:
            group = self._trial.subscription(service)
            request = [ConsumerGroupTopicPartitions(group)]
            result = self._admin.list_consumer_group_offsets(request, request_timeout=3)
            found = result[group].result(3).topic_partitions or []
            committed[service.label] = {
                tp.partition: tp.offset for tp in found if tp.topic == self._topic
            }
        lanes = [
            {
                "partition": p,
                "start": start[p],
                "end": end[p],
                "cursors": {s: max(offsets.get(p, 0), 0) for s, offsets in committed.items()},
            }
            for p in self._partitions
        ]
        lag = {
            s.label: sum(lane["end"] - lane["cursors"][s.label] for lane in lanes)  # type: ignore[index, operator]
            for s in SERVICES
        }
        retained = sum(end[p] - start[p] for p in self._partitions)
        return {"lanes": lanes, "waiting": lag, "retained": retained}

    def replay_check(self) -> dict[str, int]:
        end = self._offsets(OffsetSpec.latest())
        producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "acks": "all"})
        producer.produce(self._topic, value=SENTINEL)
        producer.flush(10)
        consumer = Consumer(
            {
                "bootstrap.servers": KAFKA_BOOTSTRAP,
                "enable.auto.commit": False,
                "group.id": f"{self._topic}.late-reader",
                "auto.offset.reset": "earliest",
            }
        )
        consumer.subscribe([self._topic])
        old = sentinels = 0
        deadline = time.monotonic() + _REPLAY_TIMEOUT_S
        while (old < sum(end.values()) or not sentinels) and time.monotonic() < deadline:
            for message in consumer.consume(1000, 0.5):
                if message.error() is None:
                    is_sentinel = message.value() == SENTINEL
                    sentinels += is_sentinel
                    old += not is_sentinel
        consumer.close()
        return {"old_orders": old, "sentinels": sentinels}

    def expire(self) -> str:
        entry = ConfigEntry("retention.ms", "1000", incremental_operation=AlterConfigOpType.SET)
        resource = ConfigResource(ResourceType.TOPIC, self._topic, incremental_configs=[entry])
        futures = self._admin.incremental_alter_configs([resource])
        futures[resource].result(10)
        return "Topic retention lowered from 1 day to 1 second"
