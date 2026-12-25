"""Runs one trial through its phases: one broker, one configuration, one set of evidence."""

from __future__ import annotations

import asyncio
import hashlib
import time
from collections.abc import Awaitable, Callable
from typing import Any

import numpy as np

from brokerbench.collectors.helper import HelperClient
from brokerbench.collectors.runtime import RuntimeCollector
from brokerbench.core.control import Control
from brokerbench.core.ledger import DoneMap, PublishLog
from brokerbench.core.models import ActionRequest, Anchor
from brokerbench.core.schedule import arrival_offsets_ns
from brokerbench.core.trial import Trial
from brokerbench.runner.admin import make_admin
from brokerbench.runner.clients import ClientFleet
from brokerbench.runner.faults import FaultController
from brokerbench.runner.progress import Progress
from brokerbench.runner.safety import SafetyMonitor
from brokerbench.runner.sampler import Sampler
from brokerbench.runner.summary import Summary
from brokerbench.runner.telemetry import TelemetryLog

TICK_S = 0.25
TRACE_FLUSH = 60
CLIENT_START_TIMEOUT_S = 60
PHASE_LEAD_NS = 300_000_000  # lets every producer see the start time before it arrives
UNPACED_LOAD_LIMIT_S = 600


class TrialStopped(Exception):
    """The trial ended early on purpose: cancelled, or a safety limit was reached."""


async def no_rendezvous() -> None:
    """Isolated trials start their load as soon as they are ready."""


class TrialRun:
    def __init__(
        self,
        trial: Trial,
        experiment: str,
        helper: HelperClient,
        safety: SafetyMonitor,
        rendezvous: Callable[[], Awaitable[Any]] = no_rendezvous,
    ) -> None:
        self.trial = trial
        self._helper = helper
        self._safety = safety
        self._rendezvous = rendezvous
        runtime = RuntimeCollector()
        self._admin = make_admin(trial, runtime)
        self._sampler = Sampler(trial, helper, runtime, self._admin)
        self._control = Control()
        self._telemetry = TelemetryLog(trial, experiment)
        self._fleet = ClientFleet(trial)
        self._faults = FaultController(trial, self._control, self._telemetry, helper)
        self._progress: Progress | None = None
        self._stop_reason: str | None = None
        load = trial.config.planned_load_s
        self._sample_every_s = 1.0 if load and load > 90 else 0.5

    def cancel(self, reason: str = "Cancelled by the user") -> None:
        self._stop_reason = self._stop_reason or reason

    async def act(self, request: ActionRequest) -> None:
        if self._telemetry.phase not in ("load", "drain"):
            raise ValueError("Faults can only be injected while orders are flowing")
        await self._faults.apply(request.action, request.services, request.value, "manual")

    async def execute(self) -> dict[str, Any]:
        """Returns status, note, fixture hash and summary. Evidence is kept on early stops."""
        monitor = asyncio.create_task(self._monitor())
        status, note = "completed", None
        try:
            await self._phases()
        except TrialStopped as stop:
            status, note = "aborted", str(stop)
        except Exception as error:
            status, note = "failed", f"{type(error).__name__}: {error}"
        finally:
            monitor.cancel()
            await self._shut_down()
        self._telemetry.enter("reconcile")
        summary = None
        if self._telemetry_has_load():
            summary = await asyncio.to_thread(lambda: Summary(self.trial).build())
        self._telemetry.emit("finished", {"status": status, "note": note})
        self._telemetry.close()
        self._admin.close()
        return {"status": status, "note": note, "fixture": self._fixture(), "summary": summary}

    # Phases ------------------------------------------------------------------------------

    async def _phases(self) -> None:
        cfg = self.trial.config
        self._prepare_files()
        self._telemetry.enter("starting")
        await self._helper.broker("reset", self.trial.broker)
        await self._helper.broker("start", self.trial.broker)
        await self._admin.wait_ready()

        self._telemetry.enter("idle")
        await self._hold(cfg.idle_s)

        self._telemetry.enter("connecting")
        await self._admin.create()
        self._sampler.native_enabled = True
        await self._fleet.start_workers()
        await self._fleet.start_generators()
        await self._until(self._clients_ready, CLIENT_START_TIMEOUT_S, "clients did not connect")

        if cfg.warmup_events:
            await self._warm_up()
        await self._rendezvous()
        await self._load()
        await self._drain()

        self._telemetry.enter("cooldown")
        await self._hold(cfg.cooldown_s)
        if cfg.replay_check:
            self._telemetry.emit("replay", await self._admin.replay_check())
        if cfg.cleanup_s:
            self._telemetry.enter("cleanup")
            self._telemetry.emit("note", {"text": await self._admin.expire()})
            await self._hold(cfg.cleanup_s)

    def _prepare_files(self) -> None:
        cfg, folder = self.trial.config, self.trial.dir
        warm = arrival_offsets_ns(cfg.warmup_events, cfg.rate)
        load = arrival_offsets_ns(cfg.events, cfg.rate, cfg.spike)
        PublishLog.create(folder, np.concatenate([warm, load]))
        DoneMap.create_all(folder, cfg.total_events)
        (folder / "state").mkdir()
        self._control.save(folder)

    def _clients_ready(self) -> bool:
        producers = len(self._fleet.generator_marks("ready"))
        return self._fleet.workers_ready() and producers == self.trial.config.producers

    async def _warm_up(self) -> None:
        cfg = self.trial.config
        self._telemetry.enter("warmup")
        self._begin("warmup", 0, cfg.warmup_events)
        limit = cfg.warmup_s * 2 + cfg.drain_timeout_s
        await self._until(lambda: self._is_settled("warm"), limit, "warm-up did not finish")

    async def _load(self) -> None:
        cfg = self.trial.config
        self._telemetry.enter("load")
        start = self._begin("load", cfg.warmup_events, cfg.total_events)
        self._telemetry.emit("load_started", {"t0_ns": start})
        planned = cfg.planned_load_s
        limit = UNPACED_LOAD_LIMIT_S if planned is None else planned * 2 + 60
        schedule = asyncio.create_task(self._scheduled_faults(Anchor.LOAD_START, start))
        try:
            await self._until(self._all_sent, limit, None)
        finally:
            schedule.cancel()
        if not self._all_sent():
            self._control.stop_publishing = True
            self._control.save(self.trial.dir)

    async def _drain(self) -> None:
        self._telemetry.enter("drain")
        schedule = asyncio.create_task(self._scheduled_faults(Anchor.LOAD_END, time.monotonic_ns()))
        last = max(
            (f.offset_s for f in self.trial.config.faults if f.anchor is Anchor.LOAD_END),
            default=0,
        )
        try:
            await self._until(
                lambda: schedule.done() and self._is_settled("finished"),
                self.trial.config.drain_timeout_s + last,
                None,
            )
        finally:
            schedule.cancel()

    def _begin(self, phase: str, first: int, last: int) -> int:
        self._progress = Progress(self.trial, first, last)
        start = time.monotonic_ns() + PHASE_LEAD_NS
        self._control.phase_start_ns[phase] = start
        self._control.save(self.trial.dir)
        return start

    def _all_sent(self) -> bool:
        return len(self._fleet.generator_marks("finished")) == self.trial.config.producers

    def _is_settled(self, mark: str) -> bool:
        """Every producer has reached `mark`, and every accepted order has a result."""
        if self._progress is None:
            return False
        marks = len(self._fleet.generator_marks(mark))
        return marks == self.trial.config.producers and self._progress.counts.pending == 0

    async def _scheduled_faults(self, anchor: Anchor, origin_ns: int) -> None:
        begun = origin_ns / 1e9  # time.monotonic() and monotonic_ns() share one clock
        faults = [f for f in self.trial.config.faults if f.anchor is anchor]
        for fault in sorted(faults, key=lambda f: f.offset_s):
            await asyncio.sleep(max(0.0, begun + fault.offset_s - time.monotonic()))
            await self._faults.apply_scheduled(fault)

    # Waiting and monitoring ----------------------------------------------------------------

    async def _until(
        self, condition: Callable[[], bool], limit_s: float, failure: str | None
    ) -> None:
        """Wait for `condition`. On timeout raise `failure`, or carry on when it is None."""
        deadline = time.monotonic() + limit_s
        while not condition():
            self._check_stopped()
            if time.monotonic() >= deadline:
                if failure:
                    raise TimeoutError(failure)
                return
            await asyncio.sleep(0.1)

    async def _hold(self, seconds: float) -> None:
        end = time.monotonic() + seconds
        while (left := end - time.monotonic()) > 0:
            self._check_stopped()
            await asyncio.sleep(min(left, 0.2))

    def _check_stopped(self) -> None:
        if self._stop_reason:
            raise TrialStopped(self._stop_reason)

    async def _monitor(self) -> None:
        """Samples everything on a steady clock, and enforces the safety limits."""
        next_sample = time.monotonic()
        while True:
            try:
                await self._tick()
                if time.monotonic() >= next_sample:
                    next_sample = max(next_sample + self._sample_every_s, time.monotonic())
                    await self._sample()
            except Exception as error:
                self._telemetry.emit("error", {"text": f"{type(error).__name__}: {error}"})
                await asyncio.sleep(1)
            await asyncio.sleep(TICK_S)

    async def _tick(self) -> None:
        if self._progress is None:
            return
        await asyncio.to_thread(self._progress.tick)
        if traces := self._progress.take_traces():
            for start in range(0, len(traces), TRACE_FLUSH):
                self._telemetry.emit("trace", {"items": traces[start : start + TRACE_FLUSH]})
        self._faults.note_replacements(self._fleet.worker_states())

    async def _sample(self) -> None:
        data, missing, raw = await self._sampler.sample(self._progress)
        data["workers"] = self._fleet.worker_states()
        self._telemetry.emit("sample", data, missing)
        if problem := self._safety.run_problem(raw, data["host"]["cpu_pct"]):
            self.cancel(f"Safety stop: {problem}")

    # Finishing -----------------------------------------------------------------------------

    async def _shut_down(self) -> None:
        self._control.stop = True
        if self.trial.dir.joinpath("state").exists():
            self._control.save(self.trial.dir)
            await asyncio.sleep(0.5)
        try:
            await self._fleet.stop()
        except Exception as error:
            self._telemetry.emit("error", {"text": f"clients did not stop cleanly: {error}"})

    def _telemetry_has_load(self) -> bool:
        return "load" in self._control.phase_start_ns

    def _fixture(self) -> str | None:
        marks = self._fleet.generator_marks("finished")
        if len(marks) != self.trial.config.producers:
            return None
        joined = "".join(m.get("fixture_sha256", "") for m in marks)
        return hashlib.sha256(joined.encode()).hexdigest()
