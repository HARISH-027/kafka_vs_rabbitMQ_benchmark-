"""One experiment at a time: expands requests into trials and keeps the history up to date."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import uuid4

from brokerbench.collectors.helper import HelperClient, HelperError
from brokerbench.core.models import (
    ActionRequest,
    Broker,
    ExperimentRequest,
    Mode,
    Plan,
    RunConfig,
)
from brokerbench.core.store import Store, utc_now
from brokerbench.core.trial import Trial
from brokerbench.runner.safety import SafetyMonitor
from brokerbench.runner.trial_run import TrialRun, no_rendezvous

log = logging.getLogger(__name__)
REFINE_STEPS = 2


class Busy(RuntimeError):
    """Another experiment holds the lab."""


@dataclass(slots=True)
class Active:
    experiment: str
    request: ExperimentRequest
    task: asyncio.Task[None] | None = None
    cancelled: bool = False


class ExperimentQueue:
    def __init__(self, store: Store, helper: HelperClient, safety: SafetyMonitor) -> None:
        self._store = store
        self._helper = helper
        self._safety = safety
        self._active: Active | None = None
        self._runs: dict[str, TrialRun] = {}

    def state(self) -> dict[str, Any]:
        active = self._active
        return {
            "experiment": active.experiment if active else None,
            "trials": {r.trial.broker: trial_id for trial_id, r in self._runs.items()},
        }

    async def start(self, request: ExperimentRequest, extend: str | None = None) -> str:
        """Begin a new experiment, or add the other broker's run to an existing one."""
        if self._active:
            raise Busy("Another run is in progress. Wait for it to finish or cancel it.")
        self._active = Active("", request)  # reserve the lab before the first await
        try:
            sample = await self._helper.sample()
            if problem := self._safety.start_problem(sample):
                raise Busy(f"Not started, to protect the shared server: {problem}")
            identity = extend or f"{datetime.now():%Y%m%d-%H%M%S}-{uuid4().hex[:4]}"
            if not extend:
                self._store.add_experiment(identity, request)
        except BaseException:
            self._active = None
            raise
        self._active.experiment = identity
        self._active.task = asyncio.create_task(self._run(self._active))
        return identity

    async def act(self, trial_id: str, action: ActionRequest) -> None:
        if (run := self._runs.get(trial_id)) is None:
            raise KeyError(trial_id)
        await run.act(action)

    def cancel(self) -> None:
        if self._active:
            self._active.cancelled = True
        for run in self._runs.values():
            run.cancel()

    # Running -------------------------------------------------------------------------------

    async def _run(self, active: Active) -> None:
        identity, request = active.experiment, active.request
        self._store.update("experiments", identity, status="running", note=None)
        status, note = "completed", None
        try:
            await self._helper.profile(request.mode)
            self._store.update("experiments", identity, manifest=await self._helper.info())
            plan = (
                self._live
                if request.mode is Mode.LIVE
                else {Plan.STRESS: self._stress}.get(request.plan, self._repeat)
            )
            await plan(active)
            if active.cancelled:
                status, note = "aborted", "Cancelled by the user"
        except Exception as error:
            log.exception("experiment %s failed", identity)
            status, note = "failed", str(error)
        finally:
            self._store.update("experiments", identity, status=status, note=note)
            self._active = None

    async def _repeat(self, active: Active) -> None:
        """Alternate which broker goes first, so neither always meets a colder server."""
        for label, config in active.request.variants():
            for repetition in range(active.request.repetitions):
                brokers = active.request.brokers
                order = brokers if repetition % 2 == 0 else brokers[::-1]
                for broker in order:
                    if active.cancelled:
                        return
                    await self._isolated(active, broker, config, label, repetition)

    async def _stress(self, active: Active) -> None:
        """Climb until the first failing rate, then bisect towards the limit."""
        for broker in active.request.brokers:
            passed: RunConfig | None = None
            failed: RunConfig | None = None
            for label, config in active.request.variants():
                if active.cancelled:
                    return
                if await self._step(active, broker, config, label):
                    passed = config
                else:
                    failed = config
                    break
            for _ in range(REFINE_STEPS):
                if active.cancelled or not (passed and failed and passed.rate and failed.rate):
                    break
                config = self._between(passed, failed)
                ok = await self._step(active, broker, config, f"rate={config.rate:g}")
                passed, failed = (config, failed) if ok else (passed, config)

    @staticmethod
    def _between(passed: RunConfig, failed: RunConfig) -> RunConfig:
        assert passed.rate and failed.rate
        rate = round((passed.rate + failed.rate) / 2)
        events = max(1000, int(rate * (passed.planned_load_s or 60)))
        return RunConfig(**{**passed.model_dump(), "rate": rate, "events": events})

    async def _step(self, active: Active, broker: Broker, config: RunConfig, label: str) -> bool:
        result = await self._isolated(active, broker, config, label, 0)
        summary = result["summary"]
        return bool(summary and summary["slo"]["verdict"] == "pass")

    async def _isolated(
        self, active: Active, broker: Broker, config: RunConfig, label: str, repetition: int
    ) -> dict[str, Any]:
        for other in Broker:
            if other is not broker:
                await self._helper.broker("stop", other)
        return await self._trial(active, broker, config, label, repetition, no_rendezvous)

    async def _live(self, active: Active) -> None:
        barrier = asyncio.Barrier(2)

        async def one(broker: Broker) -> None:
            try:
                await self._trial(active, broker, active.request.config, "base", 0, barrier.wait)
            finally:
                await barrier.abort()  # never leave the other broker waiting

        await asyncio.gather(*(one(b) for b in active.request.brokers))

    async def _trial(
        self,
        active: Active,
        broker: Broker,
        config: RunConfig,
        label: str,
        repetition: int,
        rendezvous: Callable[[], Awaitable[Any]],
    ) -> dict[str, Any]:
        existing = self._store.experiment(active.experiment)
        position = len(existing["trials"]) if existing else 0
        trial = Trial(f"{active.experiment}-{position:02d}-{broker[0]}", broker, config)
        trial.save()
        self._store.add_trial(
            {
                "id": trial.id,
                "experiment_id": active.experiment,
                "broker": broker.value,
                "variant": label,
                "repetition": repetition,
                "position": position,
                "mode": active.request.mode.value,
                "config": config.model_dump(mode="json"),
            }
        )
        run = TrialRun(trial, active.experiment, self._helper, self._safety, rendezvous)
        self._runs[trial.id] = run
        try:
            result = await run.execute()
        finally:
            del self._runs[trial.id]
        self._store.update("trials", trial.id, finished_utc=utc_now(), **result)
        if result["status"] == "failed":
            raise RuntimeError(result["note"])
        return result


__all__ = ["Busy", "ExperimentQueue", "HelperError"]
