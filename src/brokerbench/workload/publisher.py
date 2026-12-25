"""Common publisher contract. Both brokers confirm asynchronously with bounded in-flight sends."""

from __future__ import annotations

import time
from abc import ABC, abstractmethod

from brokerbench.core.ledger import PublishLog, PublishStatus

DELIVERY_TIMEOUT_S = 30


class PublishRecorder:
    """Writes send and confirmation facts into the shared per-order arrays."""

    def __init__(self, log: PublishLog) -> None:
        self._log = log
        self.in_flight = 0

    def sent(self, seq: int) -> None:
        self._log.sent[seq] = time.monotonic_ns()
        self._log.status[seq] = PublishStatus.ATTEMPTED
        self.in_flight += 1

    def settled(self, seq: int, status: PublishStatus) -> None:
        if status is PublishStatus.CONFIRMED:
            self._log.confirmed[seq] = time.monotonic_ns()
        self._log.status[seq] = status
        self.in_flight -= 1


class Publisher(ABC):
    def __init__(self, recorder: PublishRecorder) -> None:
        self.recorder = recorder

    @abstractmethod
    async def open(self) -> None: ...

    @abstractmethod
    def submit(self, seq: int, key: str, body: bytes, headers: dict[str, str]) -> None:
        """Hand one order to the client library without waiting for its confirmation."""

    @abstractmethod
    async def breathe(self, seconds: float) -> None:
        """Let confirmations arrive for up to `seconds`."""

    @abstractmethod
    async def close(self) -> None: ...

    async def drain(self) -> None:
        deadline = time.monotonic() + DELIVERY_TIMEOUT_S + 5
        while self.recorder.in_flight and time.monotonic() < deadline:
            await self.breathe(0.01)


class SinkPublisher(Publisher):
    """Confirms instantly. Measures how fast the generator itself can go."""

    async def open(self) -> None: ...

    def submit(self, seq: int, key: str, body: bytes, headers: dict[str, str]) -> None:
        self.recorder.sent(seq)
        self.recorder.settled(seq, PublishStatus.CONFIRMED)

    async def breathe(self, seconds: float) -> None:
        time.sleep(seconds)

    async def close(self) -> None: ...
