"""Turns the ledger into verified counts. Correctness is decided per ID, never from sums."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from pathlib import Path

import numpy as np

from brokerbench.core.ledger import (
    Outcome,
    PublishLog,
    PublishStatus,
    service_records,
)
from brokerbench.core.models import SERVICES, Service
from brokerbench.core.stats import ratio

NEVER = np.iinfo(np.int64).max


@dataclass(slots=True)
class ServiceView:
    """First-success times and attempt counts for one service, indexed by order."""

    received: np.ndarray
    started: np.ndarray
    done: np.ndarray
    completed: np.ndarray
    deliveries: int
    failed_attempts: int
    dead: np.ndarray
    duplicate_attempts: int
    duplicate_effects: int
    redelivered: int
    corrupt: int
    unexpected: int
    receipt_order_violations: int | None
    completion_order_violations: int | None
    result_digest: int
    per_worker: dict[int, int]


@dataclass(slots=True)
class Reconciliation:
    generated: int = 0
    attempted: int = 0
    confirmed: int = 0
    rejected: int = 0
    uncertain: int = 0
    not_attempted: int = 0
    expected_pairs: int = 0
    confirmed_pairs: int = 0
    unique_completions: int = 0
    full_orders: int = 0
    deliveries: int = 0
    failed_attempts: int = 0
    dead_lettered: int = 0
    duplicate_attempts: int = 0
    duplicate_effects: int = 0
    redeliveries: int = 0
    corrupt: int = 0
    unexpected: int = 0
    missing_pairs: int = 0
    receipt_order_violations: int | None = None
    completion_order_violations: int | None = None
    success_pct: float | None = None
    full_order_pct: float | None = None
    missing_pct: float | None = None
    result_digest: str = ""
    missing_examples: list[str] = field(default_factory=list)

    def as_dict(self) -> dict:
        return asdict(self)


def order_violations(seq: np.ndarray, when: np.ndarray, per_order: int) -> int | None:
    """Events of the same order seen out of sequence. Not applicable to single-event orders."""
    if per_order == 1:
        return None
    by_time = np.argsort(when, kind="stable")
    ordered = seq[by_time]
    keys = ordered // per_order
    by_key = np.argsort(keys, kind="stable")
    keys, ordered = keys[by_key], ordered[by_key]
    return int(np.sum((keys[1:] == keys[:-1]) & (ordered[1:] < ordered[:-1])))


def view_service(
    trial_dir: Path, service: Service, first: int, total: int, per_order: int
) -> ServiceView:
    """Read one service's records for orders `first`..`total`, keeping the earliest success."""
    records = service_records(trial_dir, service)
    known = records["seq"] < total
    unexpected = int(np.sum(~known))
    records = records[known & (records["seq"] >= first)]
    outcome = records["outcome"]
    wins = records[outcome == Outcome.SUCCESS]
    wins = wins[np.argsort(wins["done"], kind="stable")]
    seqs, first_index = np.unique(wins["seq"], return_index=True)
    best = wins[first_index]

    def by_order(name: str) -> np.ndarray:
        column = np.full(total, NEVER, np.int64)
        column[seqs] = best[name]
        return column

    done = by_order("done")
    dead = np.zeros(total, bool)
    dead[records["seq"][outcome == Outcome.DEAD_LETTERED]] = True
    workers, counts = np.unique(best["worker"], return_counts=True)
    # A delivery is one receipt; in-process retries reuse the receipt of their first attempt.
    receipts = np.unique(records[["seq", "received"]])
    return ServiceView(
        received=by_order("received"),
        started=by_order("started"),
        done=done,
        completed=done != NEVER,
        deliveries=len(receipts),
        failed_attempts=int(np.sum(outcome == Outcome.FAILED_ATTEMPT)),
        dead=dead,
        duplicate_attempts=int(np.sum(outcome == Outcome.DUPLICATE)) + len(wins) - len(best),
        duplicate_effects=len(wins) - len(best),
        redelivered=int(np.sum(records["redelivered"])),
        corrupt=int(np.sum(records["corrupt"])),
        unexpected=unexpected,
        receipt_order_violations=order_violations(best["seq"], best["received"], per_order),
        completion_order_violations=order_violations(best["seq"], best["done"], per_order),
        result_digest=int(np.sum(best["result"].astype(np.uint64) * (best["seq"] + np.uint64(1)))),
        per_worker={int(w): int(c) for w, c in zip(workers, counts, strict=True)},
    )


def reconcile(
    publish: PublishLog, views: dict[Service, ServiceView], first: int, total: int
) -> Reconciliation:
    """Compare what was confirmed with what each service provably completed."""
    status = np.asarray(publish.status[first:total])
    confirmed = np.zeros(total, bool)
    confirmed[first:] = status == PublishStatus.CONFIRMED
    generated = total - first
    count = len(SERVICES)

    completed = np.stack([views[s].completed for s in SERVICES])
    dead = np.stack([views[s].dead & ~views[s].completed for s in SERVICES])
    missing = confirmed & ~completed & ~dead
    unique = int(completed.sum())
    full = int(completed.all(axis=0).sum())
    confirmed_pairs = int(confirmed.sum()) * count
    violations = [views[s].receipt_order_violations for s in SERVICES]
    completions = [views[s].completion_order_violations for s in SERVICES]
    examples = [f"E{seq + 1:07d}/{SERVICES[svc].label}" for svc, seq in np.argwhere(missing)[:20]]
    digest = sum(views[s].result_digest * (s + 1) for s in SERVICES) & 0xFFFFFFFFFFFFFFFF

    def total_of(name: str) -> int:
        return sum(getattr(views[s], name) for s in SERVICES)

    return Reconciliation(
        generated=generated,
        attempted=int(np.sum(status != PublishStatus.NOT_ATTEMPTED)),
        confirmed=int(confirmed.sum()),
        rejected=int(np.sum(status == PublishStatus.REJECTED)),
        uncertain=int(np.sum((status == PublishStatus.UNCERTAIN) | (status == 1))),
        not_attempted=int(np.sum(status == PublishStatus.NOT_ATTEMPTED)),
        expected_pairs=generated * count,
        confirmed_pairs=confirmed_pairs,
        unique_completions=unique,
        full_orders=full,
        deliveries=total_of("deliveries"),
        failed_attempts=total_of("failed_attempts"),
        dead_lettered=int(dead.sum()),
        duplicate_attempts=total_of("duplicate_attempts"),
        duplicate_effects=total_of("duplicate_effects"),
        redeliveries=total_of("redelivered"),
        corrupt=total_of("corrupt"),
        unexpected=total_of("unexpected"),
        missing_pairs=int(missing.sum()),
        receipt_order_violations=_sum_known(violations),
        completion_order_violations=_sum_known(completions),
        success_pct=ratio(unique, generated * count, 100),
        full_order_pct=ratio(full, generated, 100),
        missing_pct=ratio(int(missing.sum()), confirmed_pairs, 100),
        result_digest=f"{digest:016x}",
        missing_examples=examples,
    )


def _sum_known(values: list[int | None]) -> int | None:
    known = [v for v in values if v is not None]
    return sum(known) if known else None
