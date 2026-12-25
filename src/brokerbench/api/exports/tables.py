"""Rows shared by the CSV, Excel and PDF reports, so that all of them show the same numbers."""

from __future__ import annotations

from itertools import groupby
from typing import Any

from brokerbench.core.compare import compare_variant
from brokerbench.core.metrics import METRIC_BY_KEY

HEADER = (
    "Group",
    "Metric",
    "Unit",
    "Kafka (median)",
    "RabbitMQ (median)",
    "Difference",
    "Difference vs Kafka %",
    "Better",
    "Kafka runs",
    "RabbitMQ runs",
    "Kafka IQR",
    "RabbitMQ IQR",
    "Finding",
)
_FINDING = {
    "kafka": "Kafka better",
    "rabbitmq": "RabbitMQ better",
    "inconclusive": "Inconclusive",
    "context": "For context",
}


def variants(experiment: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    finished = [t for t in experiment["trials"] if t["summary"]]
    ordered = sorted(finished, key=lambda t: t["variant"])
    return {k: list(rows) for k, rows in groupby(ordered, key=lambda t: t["variant"])}


def comparisons(experiment: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {name: compare_variant(rows) for name, rows in variants(experiment).items()}


def _spread(stats: dict[str, Any]) -> str:
    if stats["n"] < 2:
        return "N/A"
    return f"{stats['q1']:.6g} to {stats['q3']:.6g}"


def comparison_rows(comparison: dict[str, Any]) -> list[tuple[Any, ...]]:
    rows = []
    for row in comparison["rows"]:
        metric, kafka, rabbit = METRIC_BY_KEY[row["key"]], row["kafka"], row["rabbitmq"]
        rows.append(
            (
                metric.group,
                metric.label,
                metric.unit,
                kafka["median"],
                rabbit["median"],
                row["difference"],
                row["difference_pct"],
                metric.better.value,
                kafka["n"],
                rabbit["n"],
                _spread(kafka),
                _spread(rabbit),
                _FINDING[row["verdict"]],
            )
        )
    return rows


def safe_cell(value: Any) -> Any:
    """Stop spreadsheet programs from running text as a formula."""
    if isinstance(value, str) and value[:1] in ("=", "+", "-", "@", "\t", "\r"):
        return "'" + value
    return "N/A" if value is None else value


def readable(value: float | None, unit: str) -> str:
    if value is None:
        return "N/A"
    if unit.startswith("bytes"):
        size, suffix = value, unit.removeprefix("bytes")
        for name in ("B", "KiB", "MiB"):
            if abs(size) < 1024:
                return f"{size:,.1f} {name}{suffix}"
            size /= 1024
        return f"{size:,.2f} GiB{suffix}"
    # The same rounding as the dashboard, so that both show the same figures.
    size = abs(value)
    digits = 0 if size >= 100 or float(value).is_integer() else 1 if size >= 10 else 2
    name = {"count": "", "%": "%"}.get(unit, f" {unit}")
    return f"{value:,.{digits}f}{name}"
