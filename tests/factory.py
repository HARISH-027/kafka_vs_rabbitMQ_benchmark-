"""Builds small, hand-checkable trials on disk without any broker."""

from __future__ import annotations

from pathlib import Path

import numpy as np

from brokerbench.core.ledger import (
    RECORD,
    Outcome,
    PublishLog,
    PublishStatus,
    RecordWriter,
    record_path,
)
from brokerbench.core.models import SERVICES, Service

MS = 1_000_000


def publish_all(folder: Path, count: int) -> PublishLog:
    PublishLog.create(folder, np.arange(count, dtype=np.int64) * MS)
    log = PublishLog(folder)
    log.sent[:] = np.arange(count) * MS + 1
    log.confirmed[:] = log.sent + 2 * MS
    log.status[:] = PublishStatus.CONFIRMED
    return log


def record(
    seq: int,
    service: Service,
    outcome: Outcome = Outcome.SUCCESS,
    *,
    done: int = 0,
    attempt: int = 1,
    worker: int = 0,
) -> np.ndarray:
    row = np.zeros(1, RECORD)
    at = done or (seq + 10) * MS
    row["seq"], row["service"], row["outcome"], row["attempt"] = seq, service, outcome, attempt
    row["received"], row["started"], row["done"], row["worker"] = at - 1000, at - 900, at, worker
    return row


def write(folder: Path, service: Service, rows: list[np.ndarray], worker: int = 0) -> None:
    writer = RecordWriter(record_path(folder, service, worker))
    for row in rows:
        writer.append(row.tobytes())
    writer.close()


def complete_everything(folder: Path, count: int, skip: tuple[int, Service] | None = None) -> None:
    for service in SERVICES:
        rows = [record(s, service) for s in range(count) if (s, service) != skip]
        write(folder, service, rows)
