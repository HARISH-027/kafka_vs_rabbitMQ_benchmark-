import numpy as np
import pytest

from brokerbench.core.compare import compare_variant
from brokerbench.core.metrics import METRICS
from brokerbench.core.stats import (
    counter_delta,
    histogram,
    latency_summary,
    median_iqr,
    pooled_percentile,
    ratio,
    time_weighted_mean,
)


def test_undefined_values_are_none_not_zero():
    assert ratio(5, 0) is None
    assert ratio(None, 5) is None
    assert ratio(0, 5) == 0
    assert latency_summary(np.empty(0))["p99"] is None
    assert time_weighted_mean([1, 2], [None, None]) is None
    assert counter_delta([None, 5]) is None
    assert median_iqr([None])["median"] is None


def test_counter_survives_a_restart():
    assert counter_delta([100, 150, None, 10, 30]) == 50 + 10 + 20


def test_gauge_mean_is_weighted_by_time():
    assert time_weighted_mean([0, 1, 10], [0, 10, 10]) == pytest.approx(9.5)


def test_pooled_percentile_uses_counts_not_an_average_of_percentiles():
    fast, slow = np.full(990, 1e6), np.full(1000, 100e6)
    pooled = pooled_percentile([histogram(fast), histogram(slow)], 50)
    assert pooled == pytest.approx(100, rel=0.13)
    assert pooled_percentile([[0] * 160], 99) is None


def trial(broker, repetition, value, fixture="same", level=None):
    flags = [{"level": level, "code": "x", "text": "x"}] if level else []
    empty = {"histogram": histogram(np.full(5, 1e6))}
    return {
        "status": "completed",
        "broker": broker,
        "repetition": repetition,
        "fixture": fixture,
        "summary": {
            "metrics": {"order_p99": {"value": value, "reason": None}},
            "flags": flags,
            "latency": {"order": empty},
        },
    }


def verdict(trials):
    comparison = compare_variant(trials)
    return next(r for r in comparison["rows"] if r["key"] == "order_p99")["verdict"], comparison


def pairs(kafka, rabbit, **extra):
    return [trial("kafka", i, v, **extra) for i, v in enumerate(kafka)] + [
        trial("rabbitmq", i, v, **extra) for i, v in enumerate(rabbit)
    ]


def test_consistent_difference_over_three_pairs_is_a_finding():
    assert verdict(pairs([10, 11, 12], [20, 21, 22]))[0] == "kafka"
    assert verdict(pairs([20, 21, 22], [10, 11, 12]))[0] == "rabbitmq"


@pytest.mark.parametrize(
    ("kafka", "rabbit"),
    [([10, 11], [20, 21]), ([10, 30, 10], [20, 20, 20]), ([10, 10, 10], [10.1, 10.2, 10.1])],
    ids=["too few pairs", "pairs disagree", "gap too small"],
)
def test_weak_evidence_is_inconclusive(kafka, rabbit):
    assert verdict(pairs(kafka, rabbit))[0] == "inconclusive"


def test_different_inputs_are_never_compared():
    trials = pairs([10, 11, 12], [20, 21, 22])
    trials[0]["fixture"] = "different"
    outcome, comparison = verdict(trials)
    assert outcome == "inconclusive"
    assert "identical" in comparison["note"]


def test_invalid_runs_are_left_out():
    trials = [*pairs([10, 11, 12], [20, 21, 22]), trial("kafka", 3, 1, level="invalid")]
    assert verdict(trials)[1]["usable"] == 6


def test_every_metric_is_fully_described():
    assert len({m.key for m in METRICS}) == len(METRICS)
    for metric in METRICS:
        assert all(metric.as_dict().values()), metric.key


def test_one_broker_alone_can_be_summarised():
    outcome, comparison = verdict([trial("kafka", 0, 10)])
    assert outcome == "inconclusive"
    assert "other broker" in comparison["note"]
    assert set(comparison["pooled_latency"]) == {"kafka"}
