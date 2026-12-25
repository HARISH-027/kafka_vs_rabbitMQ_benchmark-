"""Paired comparison of finished trials. Says "inconclusive" unless the evidence is consistent."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

from brokerbench.core.metrics import METRICS, Better
from brokerbench.core.models import Broker
from brokerbench.core.stats import median_iqr, pooled_percentile, ratio

MIN_PAIRS = 3
MIN_DIFFERENCE_PCT = 5
_POOLED = (50, 95, 99)

TrialRow = dict[str, Any]


def usable(trial: TrialRow) -> bool:
    return trial["status"] == "completed" and not any(
        f["level"] == "invalid" for f in trial["summary"]["flags"]
    )


def inputs_match(trials: list[TrialRow]) -> bool:
    """The same orders were sent: one fixture hash across every trial of the variant."""
    return len({t["fixture"] for t in trials}) <= 1


def compare_variant(trials: list[TrialRow]) -> dict[str, Any]:
    """Compare all repetitions of one configuration."""
    good = [t for t in trials if usable(t)]
    matched = inputs_match(good)
    by_broker: dict[str, list[TrialRow]] = defaultdict(list)
    for trial in good:
        by_broker[trial["broker"]].append(trial)
    pairs = _pairs(by_broker) if matched else []
    return {
        "trials": len(trials),
        "usable": len(good),
        "pairs": len(pairs),
        "inputs_match": matched,
        "note": _note(len(pairs), matched, len(trials) - len(good)),
        "rows": [_row(metric.key, metric.better, by_broker, pairs) for metric in METRICS],
        "pooled_latency": {b: _pooled(rows) for b, rows in by_broker.items() if rows},
    }


def _pairs(by_broker: dict[str, list[TrialRow]]) -> list[tuple[TrialRow, TrialRow]]:
    rabbit = {t["repetition"]: t for t in by_broker[Broker.RABBITMQ]}
    return [
        (k, rabbit[k["repetition"]]) for k in by_broker[Broker.KAFKA] if k["repetition"] in rabbit
    ]


def _note(pairs: int, matched: bool, excluded: int) -> str:
    if not matched:
        return "Not comparable: the two brokers did not receive identical orders."
    prefix = f"{excluded} invalid run(s) left out. " if excluded else ""
    if pairs == 0:
        return prefix + "Run the other broker with the same settings to compare."
    if pairs < MIN_PAIRS:
        return prefix + (
            f"Demonstration only: {pairs} pair(s). At least {MIN_PAIRS} are needed "
            "before calling a difference real."
        )
    return prefix + f"Based on {pairs} matched pairs."


def _value(trial: TrialRow, key: str) -> float | None:
    return trial["summary"]["metrics"].get(key, {}).get("value")


def _row(
    key: str,
    better: Better,
    by_broker: dict[str, list[TrialRow]],
    pairs: list[tuple[TrialRow, TrialRow]],
) -> dict[str, Any]:
    runs = {b: [_value(t, key) for t in by_broker[b]] for b in Broker}
    stats = {b: median_iqr(values) for b, values in runs.items()}
    kafka, rabbit = stats[Broker.KAFKA]["median"], stats[Broker.RABBITMQ]["median"]
    difference = None if kafka is None or rabbit is None else rabbit - kafka
    return {
        "key": key,
        **{b.value: {**stats[b], "runs": runs[b]} for b in Broker},
        "difference": difference,
        "difference_pct": ratio(difference, kafka, 100),
        "verdict": _verdict(key, better, pairs, ratio(difference, kafka, 100)),
    }


def _verdict(
    key: str, better: Better, pairs: list[tuple[TrialRow, TrialRow]], change: float | None
) -> str:
    """ "kafka" or "rabbitmq" only when every pair agrees and the gap is material."""
    if better is Better.CONTEXT:
        return "context"
    values = [(_value(k, key), _value(r, key)) for k, r in pairs]
    gaps = [r - k for k, r in values if k is not None and r is not None]
    if len(gaps) < MIN_PAIRS or change is None or abs(change) < MIN_DIFFERENCE_PCT:
        return "inconclusive"
    if not (all(g > 0 for g in gaps) or all(g < 0 for g in gaps)):
        return "inconclusive"
    rabbit_wins = (gaps[0] > 0) == (better is Better.HIGH)
    return Broker.RABBITMQ.value if rabbit_wins else Broker.KAFKA.value


def _pooled(trials: list[TrialRow]) -> dict[str, dict[str, float | None]]:
    """Percentiles over all repetitions, from summed histograms."""
    families = trials[0]["summary"]["latency"]
    return {
        family: {
            f"p{pct}": pooled_percentile(
                [t["summary"]["latency"][family]["histogram"] for t in trials], pct
            )
            for pct in _POOLED
        }
        for family in families
    }
