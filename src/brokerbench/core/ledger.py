"""On-disk evidence for one trial.

Two kinds of file, both memory-mappable and shared by every process on the host:

* publish arrays, one slot per order, written by the generator;
* completion records, appended by each worker *before* it acknowledges, so a crash between
  the business result and the acknowledgement still leaves proof of the work.

All times are CLOCK_MONOTONIC nanoseconds, which is one clock for all containers on a host.
"""

from __future__ import annotations

import os
from enum import IntEnum
from pathlib import Path
from typing import Literal

import numpy as np

from brokerbench.core.models import SERVICES, Service


class PublishStatus(IntEnum):
    NOT_ATTEMPTED = 0
    ATTEMPTED = 1
    CONFIRMED = 2
    REJECTED = 3  # returned as unroutable, or refused by the broker
    UNCERTAIN = 4  # timed out or connection lost with no answer


class Outcome(IntEnum):
    SUCCESS = 1
    FAILED_ATTEMPT = 2
    DEAD_LETTERED = 3
    DUPLICATE = 4  # already completed earlier; no second side effect


RECORD = np.dtype(
    [
        ("seq", "<u4"),
        ("service", "u1"),
        ("worker", "u1"),
        ("attempt", "u1"),
        ("outcome", "u1"),
        ("redelivered", "u1"),
        ("corrupt", "u1"),
        ("partition", "<i2"),
        ("result", "<u4"),
        ("offset", "<i8"),
        ("received", "<i8"),
        ("started", "<i8"),
        ("done", "<i8"),
    ]
)
ACK = np.dtype([("seq", "<u4"), ("partition", "<i4"), ("offset", "<i8"), ("at", "<i8")])

_PUBLISH_FIELDS = {"sched": np.int64, "sent": np.int64, "confirmed": np.int64, "status": np.uint8}


class PublishLog:
    """Per-order scheduled, sent and confirmed times plus final status."""

    def __init__(self, trial_dir: Path, mode: Literal["r", "r+"] = "r+") -> None:
        folder = trial_dir / "publish"
        self.sched, self.sent, self.confirmed, self.status = (
            np.load(folder / f"{name}.npy", mmap_mode=mode) for name in _PUBLISH_FIELDS
        )

    @staticmethod
    def create(trial_dir: Path, sched: np.ndarray) -> None:
        folder = trial_dir / "publish"
        folder.mkdir(parents=True)
        for name, dtype in _PUBLISH_FIELDS.items():
            values = sched if name == "sched" else np.zeros(len(sched), dtype)
            np.save(folder / f"{name}.npy", values.astype(dtype))


class RecordWriter:
    """Buffered append-only writer. `flush` hands bytes to the kernel, surviving a crash."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._file = os.open(path, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o640)
        self._buffer = bytearray()

    def append(self, packed: bytes) -> None:
        self._buffer += packed

    def flush(self) -> None:
        if self._buffer:
            os.write(self._file, self._buffer)
            self._buffer.clear()

    def close(self) -> None:
        self.flush()
        os.close(self._file)


class DoneMap:
    """One byte per order for one service: the idempotency check shared by its workers."""

    def __init__(self, trial_dir: Path, service: Service) -> None:
        self._bytes = np.load(self._path(trial_dir, service), mmap_mode="r+")

    @staticmethod
    def _path(trial_dir: Path, service: Service) -> Path:
        return trial_dir / "done" / f"{service.label}.npy"

    @classmethod
    def create_all(cls, trial_dir: Path, total: int) -> None:
        (trial_dir / "done").mkdir(parents=True)
        for service in SERVICES:
            np.save(cls._path(trial_dir, service), np.zeros(total, np.uint8))

    def __contains__(self, seq: int) -> bool:
        return bool(self._bytes[seq])

    def add(self, seq: int) -> None:
        self._bytes[seq] = 1


def record_path(trial_dir: Path, service: Service, worker: int) -> Path:
    return trial_dir / "ledger" / f"{service.label}-{worker}.rec"


def ack_path(trial_dir: Path, service: Service, worker: int) -> Path:
    return trial_dir / "ledger" / f"{service.label}-{worker}.ack"


def read_records(path: Path, dtype: np.dtype = RECORD, start: int = 0) -> np.ndarray:
    """Whole records from index `start`; a half-written tail is left for the next read."""
    if not path.exists():
        return np.empty(0, dtype)
    count = path.stat().st_size // dtype.itemsize - start
    if count <= 0:
        return np.empty(0, dtype)
    return np.fromfile(path, dtype=dtype, count=count, offset=start * dtype.itemsize)


def service_records(
    trial_dir: Path, service: Service, suffix: str = "rec", dtype: np.dtype = RECORD
) -> np.ndarray:
    files = sorted((trial_dir / "ledger").glob(f"{service.label}-*.{suffix}"))
    parts = [read_records(f, dtype) for f in files]
    return np.concatenate(parts) if parts else np.empty(0, dtype)
