"""Exact live counts, by tailing the same evidence files the final reconciliation uses."""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

from brokerbench.core.ledger import (
    RECORD,
    Outcome,
    PublishLog,
    PublishStatus,
    read_records,
    record_path,
)
from brokerbench.core.models import SERVICE_NAMES, SERVICES
from brokerbench.core.trial import Trial

TRACES_PER_SECOND = 20


@dataclass(slots=True)
class Counts:
    attempted: int = 0
    confirmed: int = 0
    rejected: int = 0
    uncertain: int = 0
    records: int = 0
    completions: list[int] = field(default_factory=lambda: [0] * len(SERVICES))
    full_orders: int = 0
    failed_attempts: int = 0
    dead_lettered: int = 0
    duplicates: int = 0

    @property
    def unique_completions(self) -> int:
        return sum(self.completions)

    @property
    def pending(self) -> int:
        """Confirmed service tasks with neither a result nor a dead letter yet."""
        settled = self.unique_completions + self.dead_lettered
        return max(0, self.confirmed * len(SERVICES) - settled)


class Progress:
    """Follows orders `first`..`last` of one trial. `tick` may be called at any rate."""

    def __init__(self, trial: Trial, first: int, last: int) -> None:
        self.counts = Counts()
        self._trial = trial
        self._first, self._last = first, last
        self._log = PublishLog(trial.dir, "r")
        self._read = {}  # type: dict[tuple[int, int], int]
        self._done = np.zeros((len(SERVICES), last - first), bool)
        self._per_order = np.zeros(last - first, np.uint8)
        self._latencies: list[np.ndarray] = []
        self._confirmed_before = np.zeros(last - first, bool)
        self._confirm_latencies: list[np.ndarray] = []
        rate = trial.config.rate or 1000
        self._trace_step = max(1, int(np.ceil(rate / TRACES_PER_SECOND)))
        self._pinned = first + trial.config.pinned_order - 1
        self._traces: list[dict[str, object]] = []

    @property
    def trace_step(self) -> int:
        return self._trace_step

    def tick(self) -> None:
        self._read_publishes()
        for service in SERVICES:
            for worker in range(self._trial.config.workers_per_service):
                self._read_worker(service.value, worker)

    def _read_publishes(self) -> None:
        window = slice(self._first, self._last)
        status = np.asarray(self._log.status[window])
        confirmed = status == PublishStatus.CONFIRMED
        self.counts.attempted = int(np.count_nonzero(status))
        self.counts.confirmed = int(np.count_nonzero(confirmed))
        self.counts.rejected = int(np.count_nonzero(status == PublishStatus.REJECTED))
        self.counts.uncertain = int(np.count_nonzero(status == PublishStatus.UNCERTAIN))
        fresh = np.flatnonzero(confirmed & ~self._confirmed_before)
        if len(fresh):
            self._confirmed_before[fresh] = True
            self._confirm_latencies.append(
                self._log.confirmed[self._first + fresh] - self._log.sent[self._first + fresh]
            )
            self._trace_publishes(fresh)

    def _read_worker(self, service: int, worker: int) -> None:
        key = (service, worker)
        start = self._read.get(key, 0)
        path = record_path(self._trial.dir, SERVICES[service], worker)
        records = read_records(path, RECORD, start)
        self._read[key] = start + len(records)
        records = records[(records["seq"] >= self._first) & (records["seq"] < self._last)]
        if not len(records):
            return
        outcome = records["outcome"]
        self.counts.records += len(records)
        self.counts.failed_attempts += int(np.sum(outcome == Outcome.FAILED_ATTEMPT))
        self.counts.dead_lettered += int(np.sum(outcome == Outcome.DEAD_LETTERED))
        self.counts.duplicates += int(np.sum(outcome == Outcome.DUPLICATE))
        self._complete(service, records[outcome == Outcome.SUCCESS])
        self._trace_records(records)

    def _complete(self, service: int, wins: np.ndarray) -> None:
        orders, index = np.unique(wins["seq"] - self._first, return_index=True)
        is_new = ~self._done[service][orders]
        orders, wins = orders[is_new], wins[index][is_new]
        self._done[service][orders] = True
        self._per_order[orders] += 1
        self.counts.completions[service] += len(orders)
        self.counts.full_orders += int(np.sum(self._per_order[orders] == len(SERVICES)))
        self._latencies.append(wins["done"] - self._log.sent[wins["seq"].astype(np.int64)])

    def take_latencies(self) -> tuple[np.ndarray, np.ndarray]:
        """(send to completion, send to confirmation) since the last call, in ns."""
        empty = np.empty(0, np.int64)
        done = np.concatenate(self._latencies) if self._latencies else empty
        confirm = np.concatenate(self._confirm_latencies) if self._confirm_latencies else empty
        self._latencies, self._confirm_latencies = [], []
        return done, confirm

    def take_traces(self) -> list[dict[str, object]]:
        traces, self._traces = self._traces, []
        return traces

    def _is_traced(self, seq: np.ndarray) -> np.ndarray:
        return ((seq - self._first) % self._trace_step == 0) | (seq == self._pinned)

    def _trace_publishes(self, fresh: np.ndarray) -> None:
        for index in fresh[self._is_traced(fresh + self._first)]:
            seq = self._first + int(index)
            self._traces.append(
                {
                    "seq": seq,
                    "stage": "confirmed",
                    "at": int(self._log.confirmed[seq]),
                    "sent": int(self._log.sent[seq]),
                }
            )

    def _trace_records(self, records: np.ndarray) -> None:
        for row in records[self._is_traced(records["seq"].astype(np.int64))]:
            self._traces.append(
                {
                    "seq": int(row["seq"]),
                    "stage": Outcome(row["outcome"]).name.lower(),
                    "service": SERVICE_NAMES[row["service"]],
                    "worker": int(row["worker"]),
                    "partition": int(row["partition"]),
                    "received": int(row["received"]),
                    "at": int(row["done"]),
                }
            )
