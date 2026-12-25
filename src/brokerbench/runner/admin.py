"""Creates and inspects the per-trial topology on each broker."""

from __future__ import annotations

import asyncio
import time
from abc import ABC, abstractmethod
from typing import Any

import aio_pika

from brokerbench.collectors.runtime import RuntimeCollector
from brokerbench.core.models import SERVICES, Broker
from brokerbench.core.trial import Trial, rabbitmq_url
from brokerbench.runner.kafka_calls import SENTINEL, KafkaProcess

READY_TIMEOUT_S = 90


class BrokerNotReady(RuntimeError):
    pass


class BrokerAdmin(ABC):
    def __init__(self, trial: Trial) -> None:
        self.trial = trial

    async def wait_ready(self) -> None:
        deadline = time.monotonic() + READY_TIMEOUT_S
        while time.monotonic() < deadline:
            if await self._responds():
                return
            await asyncio.sleep(0.5)
        raise BrokerNotReady(f"{self.trial.broker} did not become ready in {READY_TIMEOUT_S} s")

    @abstractmethod
    async def _responds(self) -> bool: ...

    @abstractmethod
    async def create(self) -> None:
        """Create and verify the topology for all four services."""

    @abstractmethod
    async def backlog(self) -> dict[str, Any]:
        """The broker's own view of waiting work, in its native units."""

    @abstractmethod
    async def replay_check(self) -> dict[str, int]:
        """What a brand-new subscriber receives: old orders, and one fresh sentinel."""

    @abstractmethod
    async def expire(self) -> str:
        """Make stored data eligible for deletion; returns a description of what was done."""

    def close(self) -> None:  # noqa: B027  (optional: only Kafka holds a process)
        """Release what this trial used."""


class KafkaAdmin(BrokerAdmin):
    """Kafka's client is native code, so it runs in a child process: see `kafka_calls`."""

    def __init__(self, trial: Trial) -> None:
        super().__init__(trial)
        self._calls = KafkaProcess(trial)

    async def _responds(self) -> bool:
        return await self._calls.run("responds")

    async def create(self) -> None:
        await self._calls.run("create")

    async def backlog(self) -> dict[str, Any]:
        return await self._calls.run("backlog")

    async def replay_check(self) -> dict[str, int]:
        return await self._calls.run("replay_check")

    async def expire(self) -> str:
        return await self._calls.run("expire")

    def close(self) -> None:
        self._calls.close()


class RabbitAdmin(BrokerAdmin):
    def __init__(self, trial: Trial, runtime: RuntimeCollector) -> None:
        super().__init__(trial)
        self._runtime = runtime

    async def _responds(self) -> bool:
        try:
            connection = await aio_pika.connect(rabbitmq_url(), timeout=2)
        except Exception:  # any failure here simply means "not ready yet"
            return False
        await connection.close()
        return True

    async def create(self) -> None:
        async with await aio_pika.connect(rabbitmq_url()) as connection:
            channel = await connection.channel()
            exchange = await channel.declare_exchange(
                self.trial.topic, aio_pika.ExchangeType.FANOUT, durable=True
            )
            for service in SERVICES:
                dead = self.trial.dead_letter(service)
                await channel.declare_queue(dead, durable=True)
                queue = await channel.declare_queue(
                    self.trial.subscription(service),
                    durable=True,
                    arguments={
                        "x-queue-type": "classic",
                        "x-dead-letter-exchange": "",
                        "x-dead-letter-routing-key": dead,
                    },
                )
                await queue.bind(exchange)  # raises if the broker refuses the binding

    async def backlog(self) -> dict[str, Any]:
        queues = await self._runtime.queues(self.trial)
        waiting = {
            q["service"]: None if q["ready"] is None else q["ready"] + (q["unacked"] or 0)
            for q in queues
        }
        known = [v for v in waiting.values() if v is not None]
        # A fanout copy lives in each queue, so the longest queue is what is still retained.
        return {"queues": queues, "waiting": waiting, "retained": max(known) if known else None}

    async def replay_check(self) -> dict[str, int]:
        async with await aio_pika.connect(rabbitmq_url()) as connection:
            channel = await connection.channel()
            exchange = await channel.get_exchange(self.trial.topic)
            late = await channel.declare_queue(f"{self.trial.topic}.late-reader", durable=True)
            await late.bind(exchange)
            await exchange.publish(aio_pika.Message(SENTINEL), routing_key="", mandatory=True)
            old = sentinels = 0
            quiet_polls = 0
            while quiet_polls < 5:
                message = await late.get(no_ack=True, fail=False)
                if message is None:
                    quiet_polls += 1
                    await asyncio.sleep(0.1)
                    continue
                is_sentinel = message.body == SENTINEL
                sentinels += is_sentinel
                old += not is_sentinel
            await late.delete(if_unused=False, if_empty=False)
            return {"old_orders": old, "sentinels": sentinels}

    async def expire(self) -> str:
        return "No action needed: acknowledged messages are already deletable"


def make_admin(trial: Trial, runtime: RuntimeCollector) -> BrokerAdmin:
    if trial.broker is Broker.KAFKA:
        return KafkaAdmin(trial)
    return RabbitAdmin(trial, runtime)
