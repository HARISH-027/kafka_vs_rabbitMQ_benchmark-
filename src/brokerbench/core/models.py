"""Validated run configuration, shared by the API, the runner and every client process."""

from __future__ import annotations

import hashlib
import json
from enum import IntEnum, StrEnum
from typing import Self

from pydantic import BaseModel, ConfigDict, Field, model_validator


class Broker(StrEnum):
    KAFKA = "kafka"
    RABBITMQ = "rabbitmq"


class Service(IntEnum):
    """The four independent handlers. The value is the column index in every ledger."""

    PAYMENT = 0
    INVENTORY = 1
    NOTIFICATION = 2
    ANALYTICS = 3

    @property
    def label(self) -> str:
        return self.name.lower()


SERVICES = tuple(Service)
SERVICE_NAMES = tuple(s.label for s in SERVICES)


class Mode(StrEnum):
    ISOLATED = "isolated"
    LIVE = "live"


class Plan(StrEnum):
    """How an experiment expands into trials."""

    REPEAT = "repeat"
    SWEEP = "sweep"
    STRESS = "stress"


class FaultAction(StrEnum):
    PAUSE = "pause"
    RESUME = "resume"
    DELAY = "delay"
    FAILURE = "failure"
    CRASH = "crash"
    RESTART_BROKER = "restart_broker"


class Anchor(StrEnum):
    LOAD_START = "load_start"
    LOAD_END = "load_end"


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ScheduledFault(StrictModel):
    """A fault that fires at a fixed offset, identically for both brokers."""

    anchor: Anchor = Anchor.LOAD_START
    offset_s: float = Field(0, ge=0, le=3600)
    action: FaultAction
    services: list[Service] = Field(default_factory=lambda: list(SERVICES))
    value: float = Field(0, ge=0, description="Delay in ms, or failure probability")


class Spike(StrictModel):
    """A temporary multiple of the base rate."""

    start_s: float = Field(ge=0)
    duration_s: float = Field(gt=0)
    multiplier: float = Field(gt=1, le=20)


class Slo(StrictModel):
    min_rate_pct: float = Field(98, ge=1, le=100)
    max_p99_ms: float = Field(500, gt=0)
    max_backlog_growth_pct: float = Field(0.5, ge=0, le=100)


class RunConfig(StrictModel):
    """Everything that defines one trial. Both brokers receive the same object."""

    events: int = Field(1000, ge=1000, le=2_000_000)
    payload_bytes: int = Field(1024, ge=100, le=1_048_576)
    rate: float | None = Field(100, gt=0, le=50_000, description="Orders per second; null = max")
    seed: int = Field(42, ge=0, le=2**32 - 1)
    events_per_order: int = Field(1, ge=1, le=100)
    pinned_order: int = Field(1, ge=1, description="1-based position of the traced order")

    producers: int = Field(1, ge=1, le=16)
    max_outstanding: int = Field(1000, ge=1, le=20_000, description="Per producer")
    workers_per_service: int = Field(1, ge=1, le=16)
    concurrency: int = Field(100, ge=1, le=2000, description="In-flight orders per worker")
    handler_delay_ms: float = Field(0, ge=0, le=1000)
    failure_rate: float = Field(0, ge=0, le=0.5)
    retry_cap: int = Field(3, ge=0, le=10)
    retry_backoff_ms: float = Field(50, ge=0, le=5000)

    partitions: int = Field(8, ge=1, le=64)
    linger_ms: float = Field(5, ge=0, le=1000)
    commit_interval_ms: float = Field(200, ge=10, le=5000)

    idle_s: float = Field(5, ge=0, le=600)
    warmup_s: float = Field(5, ge=0, le=300)
    drain_timeout_s: float = Field(60, ge=5, le=900)
    cooldown_s: float = Field(10, ge=0, le=120)
    cleanup_s: float = Field(15, ge=0, le=300)
    replay_check: bool = False

    spike: Spike | None = None
    faults: list[ScheduledFault] = Field(default_factory=list, max_length=20)
    slo: Slo = Field(default_factory=lambda: Slo())

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.workers_per_service > self.partitions:
            raise ValueError("workers per service cannot exceed Kafka partitions; extras sit idle")
        if self.spike and self.rate is None:
            raise ValueError("a spike needs a fixed base rate")
        if self.pinned_order > self.events:
            raise ValueError("the pinned order must be one of the generated orders")
        if self.payload_bytes >= 1_048_576 and self.events > 5_000:
            raise ValueError("1 MiB payloads are limited to 5,000 orders by the disk budget")
        return self

    @property
    def warmup_events(self) -> int:
        """Warm-up uses its own order IDs. Unpaced runs warm up with 5% of the load."""
        if self.warmup_s == 0:
            return 0
        if self.rate is None:
            return max(200, self.events // 20)
        return int(self.rate * self.warmup_s)

    @property
    def total_events(self) -> int:
        return self.warmup_events + self.events

    @property
    def planned_load_s(self) -> float | None:
        if self.rate is None:
            return None
        extra = self.spike.duration_s * (self.spike.multiplier - 1) if self.spike else 0
        return max(self.events / self.rate - extra, 0.0)

    def digest(self) -> str:
        raw = json.dumps(self.model_dump(mode="json"), sort_keys=True).encode()
        return hashlib.sha256(raw).hexdigest()[:16]


class ExperimentRequest(StrictModel):
    """One click on a run button."""

    name: str = Field("Demo run", min_length=1, max_length=80)
    preset: str = "custom"
    brokers: list[Broker] = Field(min_length=1, max_length=2)
    mode: Mode = Mode.ISOLATED
    plan: Plan = Plan.REPEAT
    repetitions: int = Field(1, ge=1, le=10)
    config: RunConfig = Field(default_factory=lambda: RunConfig())
    sweep_field: str | None = None
    sweep_values: list[float] = Field(default_factory=list, max_length=12)

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if len(set(self.brokers)) != len(self.brokers):
            raise ValueError("each broker can appear once")
        if self.mode is Mode.LIVE and len(self.brokers) != 2:
            raise ValueError("live comparison needs both brokers")
        if self.plan is not Plan.REPEAT and not (self.sweep_field and self.sweep_values):
            raise ValueError("sweeps need a field and values")
        if self.sweep_field and self.sweep_field not in RunConfig.model_fields:
            raise ValueError(f"unknown sweep field {self.sweep_field}")
        return self

    def variants(self) -> list[tuple[str, RunConfig]]:
        """Label and full config for each sweep step, or the base config alone."""
        if not self.sweep_field:
            return [("base", self.config)]
        base = self.config.model_dump()
        steps = []
        for raw in self.sweep_values:
            value = int(raw) if float(raw).is_integer() else raw
            changes: dict[str, object] = {self.sweep_field: value}
            if self.sweep_field == "rate" and self.config.planned_load_s:
                changes["events"] = max(1000, int(value * self.config.planned_load_s))
            steps.append((f"{self.sweep_field}={value:g}", RunConfig(**{**base, **changes})))
        return steps


class ActionRequest(StrictModel):
    """A manual fault from the lab page."""

    action: FaultAction
    services: list[Service] = Field(default_factory=lambda: list(SERVICES))
    value: float = Field(0, ge=0, le=1000)
