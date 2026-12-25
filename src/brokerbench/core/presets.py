"""Ready-made experiments, and the check that keeps heavy ones locked until approved."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

from brokerbench.core.models import (
    Anchor,
    Broker,
    ExperimentRequest,
    FaultAction,
    Mode,
    Plan,
    RunConfig,
    ScheduledFault,
    Service,
    Spike,
)

BOTH = [Broker.KAFKA, Broker.RABBITMQ]
GIB = 1 << 30
STARTUP_S = 25  # broker start, client connection and reconciliation, per trial
# Anything above either line needs an agreed benchmark window on this shared server.
LIGHT_EVENTS = 250_000
LIGHT_SECONDS = 12 * 60

_FORMAL: dict[str, Any] = {
    "warmup_s": 60,
    "idle_s": 30,
    "cooldown_s": 60,
    "cleanup_s": 30,
    "drain_timeout_s": 180,
}


@dataclass(frozen=True, slots=True)
class Preset:
    key: str
    title: str
    purpose: str
    group: str
    request: ExperimentRequest


def _preset(
    key: str, title: str, purpose: str, group: str, config: dict[str, Any], **request: Any
) -> Preset:
    body = ExperimentRequest(
        name=title,
        preset=key,
        brokers=request.pop("brokers", BOTH),
        config=RunConfig(**config),
        **request,
    )
    return Preset(key, title, purpose, group, body)


def _steady(rate: int, **extra: Any) -> dict[str, Any]:
    return {**_FORMAL, "rate": rate, "events": rate * 180, **extra}


_ANALYTICS = [Service.ANALYTICS]

PRESETS = (
    _preset(
        "demo",
        "Quick demo",
        "1,000 orders at 100 per second.",
        "Demo",
        {"handler_delay_ms": 5},
    ),
    _preset(
        "live",
        "Side by side",
        "Both brokers at once, to explain the flow. Never ranked.",
        "Demo",
        {"handler_delay_ms": 5, "events": 3000},
        mode=Mode.LIVE,
    ),
    _preset(
        "backlog",
        "Pause and catch up",
        "Analytics stops for 15 seconds while orders keep coming, then catches up.",
        "Demo",
        {
            "events": 6000,
            "rate": 200,
            "handler_delay_ms": 5,
            "faults": [
                ScheduledFault(offset_s=5, action=FaultAction.PAUSE, services=_ANALYTICS),
                ScheduledFault(offset_s=20, action=FaultAction.RESUME, services=_ANALYTICS),
            ],
        },
    ),
    _preset(
        "crash",
        "Worker crash",
        "Payment dies after charging but before confirming. Nothing may be lost or doubled.",
        "Demo",
        {
            "events": 4000,
            "rate": 200,
            "workers_per_service": 2,
            "handler_delay_ms": 5,
            "faults": [
                ScheduledFault(offset_s=6, action=FaultAction.CRASH, services=[Service.PAYMENT])
            ],
        },
    ),
    _preset(
        "restart",
        "Broker restart",
        "All services pause, the broker restarts, and every stored order must survive.",
        "Demo",
        {
            "events": 3000,
            "rate": 200,
            "drain_timeout_s": 120,
            "faults": [
                ScheduledFault(offset_s=0, action=FaultAction.PAUSE),
                ScheduledFault(
                    anchor=Anchor.LOAD_END, offset_s=2, action=FaultAction.RESTART_BROKER
                ),
                ScheduledFault(anchor=Anchor.LOAD_END, offset_s=20, action=FaultAction.RESUME),
            ],
        },
    ),
    _preset(
        "retries",
        "Failures and retries",
        "One attempt in five fails. Shows retries and messages given up on.",
        "Demo",
        {"events": 2000, "failure_rate": 0.2, "retry_cap": 2, "events_per_order": 5},
    ),
    _preset(
        "replay",
        "Late subscriber",
        "After everything is processed, can a new service still read the old orders?",
        "Demo",
        {"replay_check": True},
    ),
    _preset(
        "persistence",
        "Where the data lives",
        "Orders are stored with all services paused, then processed. Watch RAM and disk.",
        "Lab",
        {
            "events": 100_000,
            "rate": 5000,
            "producers": 2,
            "workers_per_service": 2,
            "warmup_s": 2,
            "idle_s": 10,
            "cooldown_s": 30,
            "cleanup_s": 45,
            "drain_timeout_s": 180,
            "replay_check": False,
            "faults": [
                ScheduledFault(offset_s=0, action=FaultAction.PAUSE),
                ScheduledFault(anchor=Anchor.LOAD_END, offset_s=10, action=FaultAction.RESUME),
            ],
        },
    ),
    _preset(
        "spike",
        "Traffic spike",
        "Ten times the normal rate for 15 seconds.",
        "Lab",
        {
            "rate": 100,
            "events": 33_000,
            "warmup_s": 10,
            "workers_per_service": 2,
            "drain_timeout_s": 120,
            "spike": Spike(start_s=60, duration_s=15, multiplier=10),
        },
    ),
    _preset(
        "low",
        "Formal: low load",
        "100 orders per second, five matched pairs.",
        "Formal",
        _steady(100),
        repetitions=5,
    ),
    _preset(
        "medium",
        "Formal: medium load",
        "1,000 orders per second, five matched pairs.",
        "Formal",
        _steady(1000, producers=2, workers_per_service=2),
        repetitions=5,
    ),
    _preset(
        "high",
        "Formal: high load",
        "10,000 orders per second, five matched pairs.",
        "Formal",
        _steady(10_000, producers=2, workers_per_service=2),
        repetitions=5,
    ),
    _preset(
        "stress",
        "Find the limit",
        "Raises the rate until a target is missed.",
        "Formal",
        {**_steady(500, producers=2, workers_per_service=2), "warmup_s": 20},
        plan=Plan.STRESS,
        sweep_field="rate",
        sweep_values=[500, 1000, 2000, 3000, 4000, 6000, 8000, 10_000],
    ),
    _preset(
        "workers",
        "More workers",
        "1 to 16 workers per service at a fixed rate.",
        "Formal",
        {**_steady(1000, producers=2, partitions=16), "events": 60_000, "warmup_s": 20},
        plan=Plan.SWEEP,
        sweep_field="workers_per_service",
        sweep_values=[1, 2, 4, 8, 16],
    ),
    _preset(
        "payload",
        "Message size",
        "100 bytes to 1 MiB at a safe fixed rate.",
        "Formal",
        {"rate": 20, "events": 1200, "warmup_s": 10, "drain_timeout_s": 120},
        plan=Plan.SWEEP,
        sweep_field="payload_bytes",
        sweep_values=[100, 1024, 10_240, 102_400, 1_048_576],
    ),
    _preset(
        "endurance",
        "Endurance, 30 minutes",
        "Looks for slow drift at a steady rate.",
        "Formal",
        {**_steady(1000, producers=2, workers_per_service=2), "events": 1_800_000},
    ),
)
PRESET_BY_KEY = {p.key: p for p in PRESETS}


def heavy_runs_allowed() -> bool:
    return os.environ.get("BB_ALLOW_HEAVY", "0") == "1"


def trial_seconds(cfg: RunConfig) -> float:
    load = cfg.planned_load_s if cfg.planned_load_s is not None else cfg.events / 2000
    faults = max((f.offset_s for f in cfg.faults if f.anchor is Anchor.LOAD_END), default=0)
    return STARTUP_S + cfg.idle_s + cfg.warmup_s + load + faults + cfg.cooldown_s + cfg.cleanup_s


def estimate(request: ExperimentRequest) -> dict[str, Any]:
    """Expected size and duration, shown before Start and used for the approval gate."""
    configs = [c for _, c in request.variants()]
    brokers = 1 if request.mode is Mode.LIVE else len(request.brokers)
    runs = request.repetitions if request.plan is not Plan.STRESS else 1
    seconds = sum(trial_seconds(c) for c in configs) * runs * brokers
    largest = max(c.total_events * c.payload_bytes for c in configs)
    # Worst case: small RabbitMQ messages are written once per queue, with ~20% overhead.
    disk = largest * 4 * 1.2
    events = sum(c.total_events for c in configs) * runs * len(request.brokers)
    heavy = events > LIGHT_EVENTS or seconds > LIGHT_SECONDS
    return {
        "trials": len(configs) * runs * len(request.brokers),
        "seconds": seconds,
        "orders": events,
        "service_tasks": events * 4,
        "peak_disk_bytes": disk,
        "heavy": heavy,
        "allowed": not heavy or heavy_runs_allowed(),
        "problems": _problems(disk, heavy),
    }


def _problems(disk: float, heavy: bool) -> list[str]:
    problems = []
    if disk > 15 * GIB:
        problems.append("Could exceed the 15 GiB disk limit for one broker")
    if heavy and not heavy_runs_allowed():
        problems.append("Needs an agreed benchmark window (BB_ALLOW_HEAVY=1 in .env)")
    return problems
