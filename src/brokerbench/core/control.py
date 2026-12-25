"""The control file: how the runner steers client processes without a side channel.

The runner replaces the file atomically; processes re-read it when its mtime changes.
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import asdict, dataclass, field
from pathlib import Path

from brokerbench.core.models import Service

POLL_NS = 50_000_000


@dataclass(slots=True)
class Control:
    phase_start_ns: dict[str, int] = field(default_factory=dict)  # "warmup" | "load"
    paused: list[int] = field(default_factory=list)
    delay_ms: dict[str, float] = field(default_factory=dict)  # by service name
    failure_rate: dict[str, float] = field(default_factory=dict)
    crash: dict[str, str] = field(default_factory=dict)  # service name -> unique request id
    stop_publishing: bool = False
    stop: bool = False

    def save(self, trial_dir: Path) -> None:
        temporary = trial_dir / ".control.tmp"
        temporary.write_text(json.dumps(asdict(self)))
        os.replace(temporary, trial_dir / "control.json")

    @staticmethod
    def load(trial_dir: Path) -> Control:
        return Control(**json.loads((trial_dir / "control.json").read_text()))


class ControlReader:
    """Cheap to call on every loop: touches the disk at most every 50 ms."""

    def __init__(self, trial_dir: Path) -> None:
        self._dir = trial_dir
        self._checked = 0
        self._mtime = 0
        self.current = Control()

    def refresh(self) -> Control:
        now = time.monotonic_ns()
        if now - self._checked >= POLL_NS:
            self._checked = now
            mtime = (self._dir / "control.json").stat().st_mtime_ns
            if mtime != self._mtime:
                self._mtime = mtime
                self.current = Control.load(self._dir)
        return self.current

    def is_paused(self, service: Service) -> bool:
        return int(service) in self.current.paused
