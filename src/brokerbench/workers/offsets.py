"""Tracks which Kafka offsets are safe to commit."""

from __future__ import annotations

from collections import deque


class OffsetTracker:
    """Commits only a contiguous prefix, so an unfinished order is never skipped."""

    def __init__(self) -> None:
        self._open: dict[int, deque[int]] = {}
        self._finished: dict[int, set[int]] = {}
        self._committable: dict[int, int] = {}

    def start(self, partition: int, offset: int) -> None:
        self._open.setdefault(partition, deque()).append(offset)

    def finish(self, partition: int, offset: int) -> None:
        window = self._open.get(partition)
        if window is None:
            return  # partition was revoked while this order was in flight
        finished = self._finished.setdefault(partition, set())
        finished.add(offset)
        while window and window[0] in finished:
            done = window.popleft()
            finished.discard(done)
            self._committable[partition] = done + 1

    def take(self) -> dict[int, int]:
        """Next offsets to commit, by partition. Empty when nothing has advanced."""
        ready, self._committable = self._committable, {}
        return ready

    def forget(self, partition: int) -> None:
        for table in (self._open, self._finished, self._committable):
            table.pop(partition, None)
