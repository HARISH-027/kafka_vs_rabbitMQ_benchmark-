import os
from types import SimpleNamespace

import pytest

from brokerbench.api.exports.tables import readable, safe_cell
from brokerbench.api.security import same_origin
from brokerbench.core.models import ExperimentRequest, RunConfig
from brokerbench.core.presets import PRESET_BY_KEY, PRESETS, estimate
from brokerbench.helper.labd import Containers
from brokerbench.runner.safety import GIB, Limits, SafetyMonitor

LIMITS = Limits(120, 100, 70, 20, 200, 15, 40)


def sample(ram=186, disk=500, io=0.0, kafka=1.0):
    return {
        "host": {"memory_available": ram * GIB, "disk_free": disk * GIB, "io_pressure": io},
        "disk": {
            "kafka": {"allocated": kafka * GIB},
            "rabbitmq": {"allocated": 0},
            "scanned_ns": 1,
        },
    }


def test_start_and_run_have_different_ram_limits():
    monitor = SafetyMonitor(LIMITS)
    assert monitor.start_problem(sample()) is None
    assert "110" in (monitor.start_problem(sample(ram=110)) or "")
    assert monitor.run_problem(sample(ram=110), 10) is None
    assert monitor.run_problem(sample(ram=99), 10)


def test_disk_limits_stop_a_run():
    assert SafetyMonitor(LIMITS).run_problem(sample(disk=150), 10)
    assert SafetyMonitor(LIMITS).run_problem(sample(kafka=16), 10)


def test_one_busy_moment_does_not_stop_a_run_but_a_busy_spell_does():
    monitor = SafetyMonitor(LIMITS)
    assert monitor.run_problem(sample(), 95) is None
    assert monitor.run_problem(sample(), 20) is None
    assert [bool(monitor.run_problem(sample(), 95)) for _ in range(5)] == [False] * 4 + [True]


def test_formal_presets_are_locked_until_approved(monkeypatch):
    monkeypatch.delenv("BB_ALLOW_HEAVY", raising=False)
    for preset in PRESETS:
        allowed = estimate(preset.request)["allowed"]
        assert allowed == (preset.group != "Formal"), preset.key
    monkeypatch.setenv("BB_ALLOW_HEAVY", "1")
    assert estimate(PRESET_BY_KEY["medium"].request)["allowed"]


def test_formal_order_counts_match_the_plan():
    totals = {k: PRESET_BY_KEY[k].request for k in ("low", "medium", "high")}
    assert sum(r.config.events * r.repetitions for r in totals.values()) == 9_990_000


def test_oversized_run_is_blocked(monkeypatch):
    monkeypatch.setenv("BB_ALLOW_HEAVY", "1")
    config = RunConfig(events=2_000_000, payload_bytes=100_000)
    request = ExperimentRequest(brokers=["kafka"], config=config)
    assert any("disk" in p for p in estimate(request)["problems"])


def test_helper_refuses_anything_but_the_two_brokers(tmp_path):
    containers = Containers(tmp_path, {"BROKERBENCH_PROJECT": "p"})
    for name in ("api", "workers", "someone-elses-container", "../kafka"):
        with pytest.raises((PermissionError, ValueError)):
            containers.stop(name)


def test_requests_from_other_sites_are_detected():
    def connection(origin):
        headers = {"host": "127.0.0.1:18081", **({"origin": origin} if origin else {})}
        return SimpleNamespace(headers=headers)

    assert same_origin(connection("http://127.0.0.1:18081"))
    assert same_origin(connection(None))
    assert not same_origin(connection("http://evil.example"))


def test_exports_neutralise_formulas_and_show_missing_values():
    assert safe_cell("=1+1") == "'=1+1"
    assert safe_cell(None) == "N/A"
    assert readable(None, "ms") == "N/A"
    assert readable(1536, "bytes") == "1.5 KiB"
    assert "BB_TOKEN" not in os.environ
