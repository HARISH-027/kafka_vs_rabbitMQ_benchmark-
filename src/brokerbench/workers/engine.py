"""Broker-independent handler logic: business result, faults, retries, idempotency, evidence.

Both workers drive this class, so Kafka and RabbitMQ run exactly the same service code.
"""

from __future__ import annotations

import hashlib
import os
import struct
import time
import zlib
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum, auto

import numpy as np

from brokerbench.core.control import ControlReader
from brokerbench.core.ledger import (
    ACK,
    RECORD,
    DoneMap,
    Outcome,
    RecordWriter,
    ack_path,
    record_path,
)
from brokerbench.core.models import Service
from brokerbench.core.payload import read_amount
from brokerbench.core.trial import Trial

CRASH_EXIT_CODE = 86


@dataclass(slots=True)
class Delivery:
    """One receipt of one order by one service."""

    seq: int
    body: bytes
    crc: int
    partition: int  # -1 for RabbitMQ
    offset: int  # Kafka offset or RabbitMQ delivery tag
    redelivered: bool
    received: int
    attempt: int = 1
    started: int = 0


class Verdict(Enum):
    DONE = auto()
    RETRY = auto()
    DEAD = auto()


class HandlerEngine:
    def __init__(self, trial: Trial, service: Service, worker: int) -> None:
        self.trial = trial
        self.service = service
        self.control = ControlReader(trial.dir)
        self._worker = worker
        self._done = DoneMap(trial.dir, service)
        self._records = RecordWriter(record_path(trial.dir, service, worker))
        self._acks = RecordWriter(ack_path(trial.dir, service, worker))

    def begin(self, delivery: Delivery) -> int:
        """Start an attempt; returns the monotonic time at which its work will be finished."""
        delivery.started = time.monotonic_ns()
        if delivery.seq in self._done:
            return delivery.started
        delay = self.control.current.delay_ms.get(
            self.service.label, self.trial.config.handler_delay_ms
        )
        return delivery.started + int(delay * 1e6)

    def finish(self, delivery: Delivery) -> Verdict:
        """Produce the business result and store the evidence. Call `flush` before acking."""
        if delivery.seq in self._done:
            self._record(delivery, Outcome.DUPLICATE, 0)
            return Verdict.DONE
        if self._should_fail(delivery):
            return self._failed(delivery)
        corrupt = zlib.crc32(delivery.body) != delivery.crc
        self._record(delivery, Outcome.SUCCESS, self._business_result(delivery.body), corrupt)
        self.flush()
        self._done.add(delivery.seq)
        self._crash_if_requested()
        return Verdict.DONE

    def _failed(self, delivery: Delivery) -> Verdict:
        if delivery.attempt > self.trial.config.retry_cap:
            self._record(delivery, Outcome.DEAD_LETTERED, 0)
            return Verdict.DEAD
        self._record(delivery, Outcome.FAILED_ATTEMPT, 0)
        delivery.attempt += 1
        return Verdict.RETRY

    def _should_fail(self, delivery: Delivery) -> bool:
        """Deterministic per (seed, order, service, attempt), so both brokers fail alike."""
        cfg = self.trial.config
        probability = self.control.current.failure_rate.get(self.service.label, cfg.failure_rate)
        if probability <= 0:
            return False
        key = f"{cfg.seed}:{delivery.seq}:{self.service}:{delivery.attempt}".encode()
        # Not CRC: its results for consecutive attempts are related, so repeats would never fail.
        draw = int.from_bytes(hashlib.blake2b(key, digest_size=8).digest())
        return draw / 2**64 < probability

    def _business_result(self, body: bytes) -> int:
        quantity, amount = read_amount(body)
        match self.service:
            case Service.PAYMENT:
                return zlib.crc32(f"auth:{amount}".encode())
            case Service.INVENTORY:
                return quantity
            case Service.NOTIFICATION:
                return zlib.crc32(f"receipt:{quantity}:{amount}".encode())
            case Service.ANALYTICS:
                return amount & 0xFFFFFFFF

    def _record(self, d: Delivery, outcome: Outcome, result: int, corrupt: bool = False) -> None:
        self._records.append(
            _RECORD_PACK(
                d.seq,
                self.service,
                self._worker,
                d.attempt,
                outcome,
                d.redelivered,
                corrupt,
                d.partition,
                result,
                d.offset,
                d.received,
                d.started,
                time.monotonic_ns(),
            )
        )

    def acked(self, seq: int, partition: int, offset: int) -> None:
        """RabbitMQ: one per message. Kafka: one per partition commit, `offset` exclusive."""
        self._acks.append(_ACK_PACK(seq, partition, offset, time.monotonic_ns()))

    def flush(self) -> None:
        self._records.flush()

    def close(self) -> None:
        self._records.close()
        self._acks.close()

    def flush_acks(self) -> None:
        self._acks.flush()

    def _crash_if_requested(self) -> None:
        """Simulate dying after the business result but before the acknowledgement."""
        request = self.control.current.crash.get(self.service.label)
        if not request or self._worker != 0:
            return
        marker = self.trial.dir / "state" / f"crashed-{request}"
        try:
            os.close(os.open(marker, os.O_CREAT | os.O_EXCL))
        except FileExistsError:
            return
        os._exit(CRASH_EXIT_CODE)


def _packer(dtype: np.dtype) -> Callable[..., bytes]:
    """struct.pack for a NumPy record layout: far quicker than building one-row arrays."""
    codes = {"u1": "B", "i2": "h", "u4": "I", "i4": "i", "i8": "q"}
    layout = "<" + "".join(codes[dtype[name].str.lstrip("<|")] for name in dtype.names or ())
    packer = struct.Struct(layout)
    assert packer.size == dtype.itemsize
    return packer.pack


_RECORD_PACK = _packer(RECORD)
_ACK_PACK = _packer(ACK)
