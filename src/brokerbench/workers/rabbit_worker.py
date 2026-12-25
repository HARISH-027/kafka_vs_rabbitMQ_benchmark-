"""One competing consumer on one service's queue."""

from __future__ import annotations

import asyncio
import json
import time

import aio_pika
from aio_pika.abc import AbstractIncomingMessage, AbstractQueue
from aio_pika.exceptions import AMQPError

from brokerbench.core.models import Service
from brokerbench.core.trial import Trial, rabbitmq_url
from brokerbench.workers.engine import Delivery, HandlerEngine, Verdict


def to_delivery(message: AbstractIncomingMessage, received: int) -> Delivery:
    headers = message.headers
    return Delivery(
        seq=int(str(headers["seq"])),
        body=message.body,
        crc=int(str(headers["crc"])),
        partition=-1,
        offset=message.delivery_tag or 0,
        redelivered=bool(message.redelivered),
        received=received,
    )


class RabbitWorker:
    """Manual acknowledgements, with prefetch equal to the configured concurrency."""

    def __init__(self, trial: Trial, service: Service, worker: int) -> None:
        self._trial = trial
        self._service = service
        self._engine = HandlerEngine(trial, service, worker)
        self._state_path = trial.dir / "state" / f"{service.label}-{worker}.json"
        self._tag: str | None = None

    async def run(self) -> None:
        connection = await aio_pika.connect_robust(rabbitmq_url(), reconnect_interval=0.5)
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=self._trial.config.concurrency)
        queue = await channel.get_queue(self._trial.subscription(self._service))
        while not self._engine.control.refresh().stop:
            await self._apply_pause(queue)
            self._engine.flush_acks()
            await asyncio.sleep(0.05)
        await connection.close()
        self._engine.close()

    async def _apply_pause(self, queue: AbstractQueue) -> None:
        paused = self._engine.control.is_paused(self._service)
        if paused and self._tag:
            await queue.cancel(self._tag)
            self._tag = None
            self._publish_state(paused)
        elif not paused and not self._tag:
            self._tag = await queue.consume(self._handle)
            self._publish_state(paused)

    async def _handle(self, message: AbstractIncomingMessage) -> None:
        delivery = to_delivery(message, time.monotonic_ns())
        verdict = Verdict.RETRY
        while verdict is Verdict.RETRY:
            if delivery.attempt > 1:
                await asyncio.sleep(self._trial.config.retry_backoff_ms / 1000)
            wait = self._engine.begin(delivery) - time.monotonic_ns()
            if wait > 0:
                await asyncio.sleep(wait / 1e9)
            verdict = self._engine.finish(delivery)
        self._engine.flush()
        try:
            if verdict is Verdict.DEAD:
                await message.reject(requeue=False)  # routed to the dead-letter queue
            else:
                await message.ack()
        except (AMQPError, ConnectionError, RuntimeError):
            return  # connection lost: the broker redelivers and the done map suppresses it
        self._engine.acked(delivery.seq, -1, delivery.offset)

    def _publish_state(self, paused: bool) -> None:
        state = {"partitions": [], "paused": paused, "changed_ns": time.monotonic_ns()}
        self._state_path.write_text(json.dumps(state))
