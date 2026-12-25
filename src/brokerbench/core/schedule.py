"""Open-loop arrival times, computed once so that both brokers share the same schedule."""

from __future__ import annotations

import numpy as np

from brokerbench.core.models import Spike

NS = 1_000_000_000


def arrival_offsets_ns(count: int, rate: float | None, spike: Spike | None = None) -> np.ndarray:
    """Nanoseconds after phase start at which each order is due. All zeros means "as fast as
    possible"."""
    index = np.arange(count, dtype=np.float64)
    if rate is None:
        return np.zeros(count, dtype=np.int64)
    if spike is None:
        return (index / rate * NS).astype(np.int64)
    before = rate * spike.start_s
    during = rate * spike.multiplier * spike.duration_s
    seconds = np.where(
        index < before,
        index / rate,
        np.where(
            index < before + during,
            spike.start_s + (index - before) / (rate * spike.multiplier),
            spike.start_s + spike.duration_s + (index - before - during) / rate,
        ),
    )
    return (seconds * NS).astype(np.int64)
