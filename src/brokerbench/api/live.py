"""Streams a trial's telemetry file over WebSocket, from any point, to any number of viewers."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path

from brokerbench.core.trial import trial_path

POLL_S = 0.2
MAX_BATCH_BYTES = 1 << 20


class TelemetryTail:
    """Reads whole lines appended since the last call."""

    def __init__(self, trial_id: str) -> None:
        self._path: Path = trial_path(trial_id) / "telemetry.jsonl"
        self._offset = 0

    def read(self) -> list[dict]:
        if not self._path.exists():
            return []
        with self._path.open("rb") as file:
            file.seek(self._offset)
            chunk = file.read(MAX_BATCH_BYTES)
        end = chunk.rfind(b"\n") + 1
        self._offset += end
        return [json.loads(line) for line in chunk[:end].splitlines()]


async def follow(trial_id: str, after_seq: int) -> AsyncIterator[list[dict]]:
    """Yields batches until the trial finishes. A reconnecting viewer passes its last seq."""
    tail = TelemetryTail(trial_id)
    while True:
        events = [e for e in await asyncio.to_thread(tail.read) if e["seq"] > after_seq]
        if events:
            yield events
            if events[-1]["kind"] == "finished":
                return
        await asyncio.sleep(POLL_S)
