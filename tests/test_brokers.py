"""Checks both real brokers, end to end, for each demonstration.

By default the newest completed run of each preset is examined, and a preset that has never run is
run first. Set BB_FRESH=1 to run every preset again (about 15 minutes, one broker at a time).
"""

from __future__ import annotations

import json
import os
import sys
from functools import cache
from pathlib import Path

import pytest

pytestmark = pytest.mark.integration
sys.path.insert(0, str(Path(__file__).parent.parent / "scripts"))


@cache
def records(preset: str) -> dict[str, dict]:
    from smoke import client, run_preset

    api = client()
    run = None
    if os.environ.get("BB_FRESH") != "1":
        done = (r for r in api.get("/api/runs").json() if r["preset"] == preset)
        run = next(
            (r for r in done if r["status"] == "completed" and "," in (r["brokers"] or "")), None
        )
    details = api.get(f"/api/runs/{run['id']}").json() if run else run_preset(api, preset)
    return {t["broker"]: t for t in details["trials"]}


def trials(preset: str) -> dict[str, dict]:
    return {broker: record["summary"] for broker, record in records(preset).items()}


@pytest.fixture(params=["kafka", "rabbitmq"])
def broker(request):
    return request.param


def value(summary: dict, key: str) -> float:
    return summary["metrics"][key]["value"]


def assert_nothing_lost(summary: dict) -> None:
    counts = summary["reconciliation"]
    assert counts["unique_completions"] + counts["dead_lettered"] == counts["expected_pairs"]
    assert counts["duplicate_effects"] == 0
    assert counts["confirmed"] * 4 == counts["expected_pairs"]


def test_a_thousand_orders_become_four_thousand_tasks(broker):
    summary = trials("demo")[broker]
    assert_nothing_lost(summary)
    assert summary["reconciliation"]["unique_completions"] == 4000


def test_both_brokers_received_identical_orders():
    fixtures = {t["fixture"] for t in records("demo").values()}
    assert len(fixtures) == 1


def test_paused_service_builds_a_backlog_then_catches_up(broker):
    summary = trials("backlog")[broker]
    assert_nothing_lost(summary)
    assert value(summary, "pending_peak") > 2000  # 15 s at 200 orders per second is 3,000


def test_crashed_worker_loses_and_doubles_nothing(broker):
    summary = trials("crash")[broker]
    assert_nothing_lost(summary)
    assert (
        summary["reconciliation"]["duplicate_attempts"] >= 1
    )  # the unconfirmed order came back and was caught


def test_stored_orders_survive_a_broker_restart(broker):
    assert_nothing_lost(trials("restart")[broker])


def test_failing_orders_are_retried_then_given_up_on(broker):
    summary = trials("retries")[broker]
    assert_nothing_lost(summary)
    assert summary["reconciliation"]["dead_lettered"] > 0
    assert value(summary, "failed_attempts") > summary["reconciliation"]["dead_lettered"]


def test_late_subscriber_reads_history_only_from_kafka(broker):
    from smoke import ROOT

    trial = records("replay")[broker]["id"]
    lines = (ROOT / "results/trials" / trial / "telemetry.jsonl").read_text().splitlines()
    result = next(e["data"] for e in map(json.loads, lines) if e["kind"] == "replay")
    assert result["sentinels"] == 1  # proves the newcomer really was connected
    orders = records("replay")[broker]["config"]["events"]
    assert result["old_orders"] >= orders if broker == "kafka" else result["old_orders"] == 0
