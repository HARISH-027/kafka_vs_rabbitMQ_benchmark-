"""Applies manual and scheduled faults through the control file, and records each one."""

from __future__ import annotations

import time
from typing import Any
from uuid import uuid4

from brokerbench.collectors.helper import HelperClient
from brokerbench.core.control import Control
from brokerbench.core.models import FaultAction, ScheduledFault, Service
from brokerbench.core.trial import Trial
from brokerbench.runner.telemetry import TelemetryLog


class FaultController:
    def __init__(
        self, trial: Trial, control: Control, telemetry: TelemetryLog, helper: HelperClient
    ) -> None:
        self._trial = trial
        self._control = control
        self._telemetry = telemetry
        self._helper = helper
        self.crash_pending: dict[str, int] = {}  # worker name -> crash request time

    async def apply(
        self, action: FaultAction, services: list[Service], value: float, origin: str
    ) -> None:
        control = self._control
        names = [s.label for s in services]
        detail: dict[str, Any] = {
            "action": action,
            "services": [int(s) for s in services],
            "value": value,
            "origin": origin,
        }
        self._telemetry.emit("fault", detail)
        match action:
            case FaultAction.PAUSE:
                control.paused = sorted({*control.paused, *map(int, services)})
            case FaultAction.RESUME:
                control.paused = [s for s in control.paused if s not in services]
            case FaultAction.DELAY:
                control.delay_ms.update(dict.fromkeys(names, min(value, 1000)))
            case FaultAction.FAILURE:
                control.failure_rate.update(dict.fromkeys(names, min(value, 0.5)))
            case FaultAction.CRASH:
                control.crash.update({n: uuid4().hex[:8] for n in names})
                now = time.monotonic_ns()
                self.crash_pending.update({f"{n}-0": now for n in names})
            case FaultAction.RESTART_BROKER:
                await self._helper.broker("restart", self._trial.broker)
        control.save(self._trial.dir)

    async def apply_scheduled(self, fault: ScheduledFault) -> None:
        await self.apply(fault.action, fault.services, fault.value, "scheduled")

    def note_replacements(self, states: dict[str, dict[str, Any]]) -> None:
        """A crashed worker is replaced once it reports a state newer than the crash."""
        for name, crashed_at in list(self.crash_pending.items()):
            state = states.get(name)
            if state and state["changed_ns"] > crashed_at + 1_000_000_000:
                del self.crash_pending[name]
                seconds = (state["changed_ns"] - crashed_at) / 1e9
                self._telemetry.emit("worker_replaced", {"worker": name, "seconds": seconds})
