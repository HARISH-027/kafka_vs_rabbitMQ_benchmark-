"""Readings over time for the report charts, taken from each run's recording."""

from __future__ import annotations

import json
from bisect import bisect_right
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from brokerbench.core.trial import trial_path

MIB = 1 << 20
NAME = {"kafka": "Kafka", "rabbitmq": "RabbitMQ"}
_WORK = ("warmup", "load", "drain")

Reading = dict[str, Any]
Points = list[tuple[float, float]]


@dataclass(frozen=True, slots=True)
class TimeChart:
    title: str
    unit: str
    read: Callable[[Reading], float | None]
    phases: tuple[str, ...] | None = None

    @property
    def heading(self) -> str:
        return f"{self.title}, {self.unit}" if self.unit == "MiB" else self.title


def _value(group: str, name: str, scale: float = 1) -> Callable[[Reading], float | None]:
    def read(data: Reading) -> float | None:
        value = (data.get(group) or {}).get(name)
        # Older recordings hold one negative rate, where the count restarted after warm-up.
        return None if value is None or value < 0 else value / scale

    return read


TIME_CHARTS = (
    TimeChart("Orders completed per second", "orders/s", _value("rates", "full_orders"), _WORK),
    TimeChart("CPU cores in use", "cores", _value("broker", "cpu_cores")),
    TimeChart("Disk space used", "MiB", _value("disk", "allocated", MIB)),
    TimeChart("RAM used", "MiB", _value("broker", "memory", MIB)),
)


@dataclass(slots=True)
class Recording:
    """One run. Time is in seconds from the first measured order, as on the dashboard."""

    broker: str
    repetition: int
    load_end: float = 0
    points: dict[str, Points] = field(default_factory=dict)

    @property
    def label(self) -> str:
        return f"{NAME[self.broker]} run {self.repetition + 1}"


def load_recording(trial: dict[str, Any]) -> Recording | None:
    """Nothing when the run never reached its measured orders, or its recording is gone."""
    path = trial_path(trial["id"]) / "telemetry.jsonl"
    if not path.exists():
        return None
    origin: int | None = None
    samples = []
    recording = Recording(trial["broker"], trial["repetition"])
    with path.open() as lines:
        for line in lines:
            if '"kind":"trace"' in line:  # most of the file, and not needed here
                continue
            event = json.loads(line)
            if event["kind"] == "load_started":
                origin = event["data"]["t0_ns"]
            elif event["kind"] == "phase" and event["data"]["name"] == "drain" and origin:
                recording.load_end = (event["mono_ns"] - origin) / 1e9
            elif event["kind"] == "sample":
                samples.append(event)
    if origin is None:
        return None
    for chart in TIME_CHARTS:
        recording.points[chart.title] = [
            ((s["mono_ns"] - origin) / 1e9, value)
            for s in samples
            if (chart.phases is None or s["phase"] in chart.phases)
            and (value := chart.read(s["data"])) is not None
        ]
    return recording


def tick_step(seconds: float) -> int:
    """A round number of seconds that gives a time axis at most eight marks."""
    return next((s for s in (5, 10, 30, 60, 120, 300, 600) if seconds / s <= 8), 1800)


def reading_at(points: Points, second: float, max_age_s: float = 5) -> float | None:
    """The latest reading at that moment; None when there is no recent one."""
    index = bisect_right(points, second, key=lambda p: p[0]) - 1
    if index < 0 or second - points[index][0] > max_age_s:
        return None
    return points[index][1]
