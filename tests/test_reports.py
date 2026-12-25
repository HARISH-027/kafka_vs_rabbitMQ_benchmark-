"""The report charts must show what was recorded, and nothing else."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from brokerbench.api.exports import series
from brokerbench.api.exports.pdf_text import headline
from brokerbench.api.exports.series import MIB, load_recording, reading_at, tick_step
from brokerbench.api.exports.tables import readable
from brokerbench.runner.sampler import Sampler

S = 1_000_000_000
TRIAL = {"id": "x-00-k", "broker": "kafka", "repetition": 0}


def _sample(second: float, phase: str, rate: float, cores: float | None) -> dict[str, Any]:
    data = {
        "rates": {"full_orders": rate},
        "broker": {"cpu_cores": cores, "memory": 2 * MIB},
        "disk": None,
    }
    return {"kind": "sample", "phase": phase, "mono_ns": int(second * S), "data": data}


@pytest.fixture
def recorded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(series, "trial_path", lambda trial: tmp_path / trial)
    folder = tmp_path / TRIAL["id"]
    folder.mkdir()
    return folder / "telemetry.jsonl"


def _write(path: Path, events: list[dict[str, Any]]) -> None:
    path.write_text("".join(json.dumps(e, separators=(",", ":")) + "\n" for e in events))


def test_readings_are_timed_from_the_first_measured_order(recorded: Path) -> None:
    _write(
        recorded,
        [
            _sample(8, "warmup", 90, 0.5),
            {"kind": "load_started", "mono_ns": 10 * S, "data": {"t0_ns": 10 * S}},
            _sample(10.5, "load", -400, 0.7),
            _sample(11, "load", 100, None),
            {"kind": "phase", "mono_ns": 12 * S, "data": {"name": "drain"}},
            _sample(20, "cooldown", 0, 0.1),
        ],
    )
    recording = load_recording(TRIAL)
    assert recording and recording.load_end == 2
    # No negative rate, nothing after the work ended, and a missing reading stays missing.
    assert recording.points["Orders completed per second"] == [(-2, 90), (1, 100)]
    assert recording.points["CPU cores in use"] == [(-2, 0.5), (0.5, 0.7), (10, 0.1)]
    assert recording.points["RAM used"][0] == (-2, 2)
    assert recording.points["Disk space used"] == []


def test_a_run_without_measured_orders_has_no_charts(recorded: Path) -> None:
    assert load_recording(TRIAL) is None
    _write(recorded, [_sample(8, "warmup", 90, 0.5)])
    assert load_recording(TRIAL) is None


def test_an_old_reading_is_not_repeated() -> None:
    points = [(0.0, 1.0), (1.0, 2.0)]
    assert [reading_at(points, s) for s in (-1, 0, 1, 6, 7)] == [None, 1, 2, 2, None]


def test_time_axis_steps_are_round() -> None:
    assert [tick_step(s) for s in (38, 60, 366, 1900)] == [5, 10, 60, 300]


def test_rates_never_mix_warm_up_with_measured_orders() -> None:
    def progress(done: int) -> Any:
        counts = SimpleNamespace(
            attempted=done, confirmed=done, unique_completions=done, full_orders=done, records=done,
            rejected=0, uncertain=0, failed_attempts=0, pending=0, dead_lettered=0, duplicates=0,
            completions=[0, 0, 0, 0],
        )  # fmt: skip
        return SimpleNamespace(counts=counts, take_latencies=lambda: ([], []))

    sampler = Sampler(None, None, None, None)  # type: ignore[arg-type]
    warmup, measured = progress(900), progress(10)
    assert sampler._work(warmup)["rates"] is None
    assert sampler._work(warmup)["rates"]["full_orders"] == 0
    assert sampler._work(measured)["rates"] is None
    measured.counts.full_orders = 20
    assert sampler._work(measured)["rates"]["full_orders"] > 0


def test_report_headline_quotes_medians_and_the_least_complete_run() -> None:
    def rows(kafka_done: list[float | None], rabbit_done: list[float | None]) -> dict[str, Any]:
        return {
            "full_order_pct": {"kafka": {"runs": kafka_done}, "rabbitmq": {"runs": rabbit_done}},
            "order_p99": {"kafka": {"median": 12.26}, "rabbitmq": {"median": 20.13}},
        }

    assert headline(rows([100, 100], [100, 100]), faults=False) == (
        "Both completed every order. 99 in 100 finished within 12.3 ms on Kafka "
        "and 20.1 ms on RabbitMQ."
    )
    assert "Kafka completed 90% of orders" in headline(rows([90, 100], [100, 100]), faults=False)
    assert "on purpose" in headline(rows([100], [100]), faults=True)
    assert headline(rows([100], []), faults=False).startswith("Kafka completed 100% of orders")
    assert headline(rows([], []), faults=False) == "No run finished."


def test_values_are_rounded_as_on_the_dashboard() -> None:
    shown = [readable(v, "ms") for v in (5.34, 12.26, 180.01, 5, 2_700_000.4)]
    assert shown == ["5.34 ms", "12.3 ms", "180 ms", "5 ms", "2,700,000 ms"]
    assert [readable(100, "%"), readable(3, "count"), readable(None, "ms")] == ["100%", "3", "N/A"]
