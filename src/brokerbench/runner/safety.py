"""Host protection: refuses to start, or stops a run, when the shared server is short."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any

GIB = 1 << 30
_CPU_STRIKES = 5  # consecutive samples, so that one busy instant does not end a run


def _limit(name: str) -> float:
    return float(os.environ[name])


@dataclass(frozen=True, slots=True)
class Limits:
    start_ram_gib: float
    min_ram_gib: float
    max_cpu_pct: float
    max_io_pct: float
    min_disk_gib: float
    broker_disk_gib: float
    lab_disk_gib: float

    @staticmethod
    def from_env() -> Limits:
        return Limits(
            _limit("BB_MIN_START_RAM_GIB"),
            _limit("BB_MIN_RAM_GIB"),
            _limit("BB_MAX_HOST_CPU_PCT"),
            _limit("BB_MAX_IO_PRESSURE_PCT"),
            _limit("BB_MIN_FREE_DISK_GIB"),
            _limit("BB_MAX_BROKER_DISK_GIB"),
            _limit("BB_MAX_LAB_DISK_GIB"),
        )


class SafetyMonitor:
    def __init__(self, limits: Limits) -> None:
        self._limits = limits
        self._cpu_strikes = 0
        self._io_strikes = 0

    def start_problem(self, sample: dict[str, Any]) -> str | None:
        available = sample["host"]["memory_available"] / GIB
        if available < self._limits.start_ram_gib:
            return (
                f"Only {available:.0f} GiB of server RAM is available; "
                f"runs need at least {self._limits.start_ram_gib:.0f} GiB to start"
            )
        return self._hard_problem(sample)

    def run_problem(self, sample: dict[str, Any], host_cpu_pct: float | None) -> str | None:
        limits = self._limits
        self._cpu_strikes = self._cpu_strikes + 1 if (host_cpu_pct or 0) > limits.max_cpu_pct else 0
        io = sample["host"]["io_pressure"] or 0
        self._io_strikes = self._io_strikes + 1 if io > limits.max_io_pct else 0
        if self._cpu_strikes >= _CPU_STRIKES:
            return f"Server CPU stayed above {limits.max_cpu_pct:.0f}%"
        if self._io_strikes >= _CPU_STRIKES:
            return f"Server I/O pressure stayed above {limits.max_io_pct:.0f}%"
        return self._hard_problem(sample)

    def _hard_problem(self, sample: dict[str, Any]) -> str | None:
        limits, host, disk = self._limits, sample["host"], sample["disk"]
        if host["memory_available"] < limits.min_ram_gib * GIB:
            return f"Server RAM fell below {limits.min_ram_gib:.0f} GiB available"
        if host["disk_free"] < limits.min_disk_gib * GIB:
            return f"Disk space fell below {limits.min_disk_gib:.0f} GiB free"
        sizes = {name: v["allocated"] for name, v in disk.items() if isinstance(v, dict)}
        for name in ("kafka", "rabbitmq"):
            if sizes.get(name, 0) > limits.broker_disk_gib * GIB:
                return f"{name} data passed its {limits.broker_disk_gib:.0f} GiB limit"
        if sum(sizes.values()) > limits.lab_disk_gib * GIB:
            return f"The lab passed its {limits.lab_disk_gib:.0f} GiB disk limit"
        return None
