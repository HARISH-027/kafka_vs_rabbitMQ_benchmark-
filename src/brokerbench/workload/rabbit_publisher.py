"""RabbitMQ publisher: persistent messages, mandatory routing, publisher confirms."""

from __future__ import annotations

import asyncio
import time

import aio_pika
from aio_pika.abc import AbstractRobustChannel, AbstractRobustConnection, AbstractRobustExchange
from aio_pika.exceptions import AMQPError, DeliveryError

from brokerbench.core.ledger import PublishStatus
from brokerbench.core.trial import Trial, rabbitmq_url
from brokerbench.workload.publisher import DELIVERY_TIMEOUT_S, Publisher, PublishRecorder

_RETRY_PAUSE_S = 0.25


class RabbitPublisher(Publisher):
    def __init__(self, recorder: PublishRecorder, trial: Trial) -> None:
        super().__init__(recorder)
        self._trial = trial
        self._tasks: set[asyncio.Task[None]] = set()
        self._connection: AbstractRobustConnection
        self._channel: AbstractRobustChannel
        self._exchange: AbstractRobustExchange

    async def open(self) -> None:
        self._connection = await aio_pika.connect_robust(rabbitmq_url(), reconnect_interval=0.5)
        self._channel = await self._connection.channel(  # type: ignore[assignment]
            publisher_confirms=True, on_return_raises=True
        )
        self._exchange = await self._channel.get_exchange(  # type: ignore[assignment]
            self._trial.topic
        )

    def submit(self, seq: int, key: str, body: bytes, headers: dict[str, str]) -> None:
        message = aio_pika.Message(
            body,
            headers=dict(headers),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=headers["event"],
        )
        self.recorder.sent(seq)
        task = asyncio.get_running_loop().create_task(self._publish(seq, key, message))
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _publish(self, seq: int, key: str, message: aio_pika.Message) -> None:
        """Retry connection failures until the same delivery timeout Kafka's producer uses."""
        deadline = time.monotonic() + DELIVERY_TIMEOUT_S
        while True:
            try:
                await self._exchange.publish(
                    message,
                    routing_key=key,
                    mandatory=True,
                    timeout=max(0.1, deadline - time.monotonic()),
                )
                status = PublishStatus.CONFIRMED
            except DeliveryError:
                status = PublishStatus.REJECTED
            except (AMQPError, ConnectionError, TimeoutError, RuntimeError):
                if time.monotonic() < deadline:
                    await asyncio.sleep(_RETRY_PAUSE_S)
                    continue
                status = PublishStatus.UNCERTAIN
            self.recorder.settled(seq, status)
            return

    async def breathe(self, seconds: float) -> None:
        await asyncio.sleep(seconds)

    async def close(self) -> None:
        for task in self._tasks:
            task.cancel()
        await self._connection.close()
