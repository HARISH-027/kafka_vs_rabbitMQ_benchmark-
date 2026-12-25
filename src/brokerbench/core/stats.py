"""Statistics used in summaries. Undefined results are None, never zero."""

from __future__ import annotations

from collections.abc import Sequence
from itertools import pairwise

import numpy as np

MS = 1e6
# 20 buckets per decade from 0.01 ms to 1,000 s: at most 12% wide, and mergeable across runs.
HISTOGRAM_EDGES_MS = np.logspace(-2, 6, 161)


def ratio(numerator: float | None, denominator: float | None, scale: float = 1) -> float | None:
    if numerator is None or not denominator:
        return None
    return scale * numerator / denominator


def latency_summary(values_ns: np.ndarray) -> dict[str, float | int | None]:
    """Exact percentiles from raw values, not from histogram buckets."""
    if len(values_ns) == 0:
        return {"count": 0, "mean": None, "p50": None, "p95": None, "p99": None, "max": None}
    ms = values_ns / MS
    p50, p95, p99 = np.percentile(ms, [50, 95, 99])
    return {
        "count": len(ms),
        "mean": float(ms.mean()),
        "p50": float(p50),
        "p95": float(p95),
        "p99": float(p99),
        "max": float(ms.max()),
    }


def histogram(values_ns: np.ndarray) -> list[int]:
    clipped = np.clip(values_ns / MS, HISTOGRAM_EDGES_MS[0], HISTOGRAM_EDGES_MS[-1])
    return np.histogram(clipped, HISTOGRAM_EDGES_MS)[0].tolist()


def pooled_percentile(histograms: Sequence[Sequence[int]], pct: float) -> float | None:
    """Percentile across runs from summed bucket counts (never an average of percentiles)."""
    counts = np.sum(np.asarray(histograms, dtype=np.int64), axis=0)
    total = int(counts.sum())
    if total == 0:
        return None
    bucket = int(np.searchsorted(np.cumsum(counts), total * pct / 100))
    return float(HISTOGRAM_EDGES_MS[bucket + 1])


def time_weighted_mean(times: Sequence[float], values: Sequence[float | None]) -> float | None:
    """Mean of a sampled gauge, weighting each reading by how long it held."""
    known = [(t, v) for t, v in zip(times, values, strict=True) if v is not None]
    if not known:
        return None
    if len(known) == 1:
        return known[0][1]
    t = np.array([k[0] for k in known])
    v = np.array([k[1] for k in known], dtype=float)
    span = t[-1] - t[0]
    return float(np.sum((v[1:] + v[:-1]) / 2 * np.diff(t)) / span) if span > 0 else float(v.mean())


def counter_delta(values: Sequence[float | None]) -> float | None:
    """Growth of a monotonic counter, treating any decrease as a restart from zero."""
    known = [v for v in values if v is not None]
    if len(known) < 2:
        return None
    return float(sum(b - a if b >= a else b for a, b in pairwise(known)))


def median_iqr(values: Sequence[float | None]) -> dict[str, float | int | None]:
    known = [v for v in values if v is not None]
    if not known:
        return {"n": 0, "median": None, "q1": None, "q3": None}
    q1, median, q3 = np.percentile(known, [25, 50, 75])
    return {"n": len(known), "median": float(median), "q1": float(q1), "q3": float(q3)}
