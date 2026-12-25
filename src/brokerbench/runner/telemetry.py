"""Append-only event stream for one trial. The dashboard replays exactly this file."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from typing import Any

from brokerbench.core.trial import Trial


class TelemetryLog:
    def __init__(self, trial: Trial, experiment: str) -> None:
        self._trial = trial
        self._experiment = experiment
        self._file = (trial.dir / "telemetry.jsonl").open("a", buffering=1)
        self._seq = 0
        self.phase = "preparing"

    def emit(self, kind: str, data: dict[str, Any], missing: dict[str, str] | None = None) -> None:
        """`missing` maps a field to the reason it has no value; such fields stay null."""
        event = {
            "schema": 1,
            "experiment": self._experiment,
            "trial": self._trial.id,
            "broker": self._trial.broker,
            "seq": self._seq,
            "phase": self.phase,
            "kind": kind,
            "timestamp_utc": datetime.now(UTC).isoformat(timespec="milliseconds"),
            "mono_ns": time.monotonic_ns(),
            "data": data,
            "missing": missing or {},
        }
        self._seq += 1
        self._file.write(json.dumps(event, separators=(",", ":")) + "\n")

    def enter(self, phase: str) -> None:
        self.phase = phase
        self.emit("phase", {"name": phase})

    def close(self) -> None:
        self._file.close()
