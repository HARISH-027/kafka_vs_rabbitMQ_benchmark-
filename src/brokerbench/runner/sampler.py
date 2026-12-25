"""Combines progress, cgroup, runtime and native broker readings into one sample per tick."""

from __future__ import annotations

import asyncio
import os
import time
from typing import Any

import numpy as np

from brokerbench.collectors.helper import HelperClient
from brokerbench.collectors.runtime import RuntimeCollector
from brokerbench.core.models import SERVICE_NAMES
from brokerbench.core.stats import MS, ratio
from brokerbench.core.trial import Trial
from brokerbench.runner.admin import BrokerAdmin
from brokerbench.runner.progress import Progress

_COUNTERS = (
    "cpu_usec",
    "throttled_usec",
    "rbytes",
    "wbytes",
    "rios",
    "wios",
    "rx_bytes",
    "tx_bytes",
)
_RATE_FIELDS = ("attempted", "confirmed", "unique_completions", "full_orders", "records")
Missing = dict[str, str]


class Sampler:
    def __init__(
        self, trial: Trial, helper: HelperClient, runtime: RuntimeCollector, admin: BrokerAdmin
    ) -> None:
        self._trial = trial
        self._helper = helper
        self._runtime = runtime
        self._admin = admin
        self._last: dict[str, Any] | None = None
        self._last_counts: tuple[Progress, int, dict[str, int]] | None = None
        self.native_enabled = False

    async def sample(self, progress: Progress | None) -> tuple[dict[str, Any], Missing, dict]:
        """Returns (fields, reasons for missing fields, raw helper sample)."""
        raw, runtime, native = await asyncio.gather(
            self._helper.sample(), self._read_runtime(), self._read_native()
        )
        missing: Missing = {}
        data: dict[str, Any] = {}
        data.update(self._work(progress))
        data.update(self._broker(raw, missing))
        data["clients"] = self._clients(raw)
        data["host"] = self._host(raw)
        for name, (value, reason) in {"runtime": runtime, "native": native}.items():
            data[name] = value
            if reason:
                missing[name] = reason
        self._last = raw
        return data, missing, raw

    async def _read_runtime(self) -> tuple[dict | None, str | None]:
        try:
            return await self._runtime.read(self._trial.broker), None
        except Exception as error:
            return None, f"Prometheus did not answer: {type(error).__name__}"

    async def _read_native(self) -> tuple[dict | None, str | None]:
        if not self.native_enabled:
            return None, "topology not created yet"
        try:
            return await asyncio.wait_for(self._admin.backlog(), 4), None
        except Exception as error:
            return None, f"broker did not answer: {type(error).__name__}"

    def _work(self, progress: Progress | None) -> dict[str, Any]:
        if progress is None:
            return {"counts": None, "rates": None, "latency": None}
        now = time.monotonic_ns()
        counts = progress.counts
        totals = {name: getattr(counts, name) for name in _RATE_FIELDS}
        rates = None
        # Warm-up and measured orders are counted separately: never subtract one from the other.
        if self._last_counts and self._last_counts[0] is progress:
            _, then, before = self._last_counts
            rates = {k: (v - before[k]) / ((now - then) / 1e9) for k, v in totals.items()}
        self._last_counts = (progress, now, totals)
        done, confirm = progress.take_latencies()
        return {
            "counts": {
                **totals,
                "rejected": counts.rejected,
                "uncertain": counts.uncertain,
                "failed_attempts": counts.failed_attempts,
                "pending": counts.pending,
                "dead_lettered": counts.dead_lettered,
                "duplicates": counts.duplicates,
                "services": dict(zip(SERVICE_NAMES, counts.completions, strict=True)),
            },
            "rates": rates,
            "latency": {"completion": _window(done), "confirm": _window(confirm)},
        }

    def _broker(self, raw: dict[str, Any], missing: Missing) -> dict[str, Any]:
        name = self._trial.broker
        disk = raw["disk"].get(name)
        now = raw["containers"][name]
        if now is None:
            missing["broker"] = "container is not running"
            return {"broker": None, "disk": disk}
        before = self._last["containers"][name] if self._last else None
        elapsed = (raw["monotonic_ns"] - self._last["monotonic_ns"]) / 1e9 if self._last else 0
        return {
            "broker": {
                "cpu_cores": _rate(before, now, "cpu_usec", elapsed * 1e6),
                "cpu_limit": now["cpu_limit"],
                "memory": now["memory"],
                "memory_limit": now["memory_limit"],
                "anon": now["anon"],
                "file": now["file"],
                "kernel": now["kernel"],
                "inactive_file": now["inactive_file"],
                "read_bps": _rate(before, now, "rbytes", elapsed),
                "write_bps": _rate(before, now, "wbytes", elapsed),
                "read_iops": _rate(before, now, "rios", elapsed),
                "write_iops": _rate(before, now, "wios", elapsed),
                "rx_bps": _rate(before, now, "rx_bytes", elapsed),
                "tx_bps": _rate(before, now, "tx_bytes", elapsed),
                **{f"total_{c}": now[c] for c in _COUNTERS},
            },
            "disk": disk,
        }

    def _clients(self, raw: dict[str, Any]) -> dict[str, Any]:
        """CPU as a share of each client's own limit: near 100% means the client is the
        bottleneck, not the broker."""
        elapsed = (raw["monotonic_ns"] - self._last["monotonic_ns"]) / 1e9 if self._last else 0
        result: dict[str, Any] = {}
        for name in ("generator", "workers", "runner"):
            now = raw["containers"][name]
            before = self._last["containers"][name] if self._last else None
            cores = _rate(before, now, "cpu_usec", elapsed * 1e6)
            result[name] = {
                "cpu_cores": cores,
                "cpu_pct": ratio(cores, now["cpu_limit"], 100) if now else None,
                "memory": now["memory"] if now else None,
            }
        return result

    def _host(self, raw: dict[str, Any]) -> dict[str, Any]:
        host = raw["host"]
        before = self._last["host"] if self._last else None
        cpu = None
        if before:
            busy = host["cpu_busy_ticks"] - before["cpu_busy_ticks"]
            cpu = ratio(busy, host["cpu_total_ticks"] - before["cpu_total_ticks"], 100)
        swapped = before and host["swap_out_pages"] - before["swap_out_pages"]
        keep = (
            "memory_total",
            "memory_available",
            "io_pressure",
            "cpu_pressure",
            "disk_free",
            "disk_total",
        )
        return {
            "cpu_pct": cpu,
            "external_cpu_pct": self._external(cpu, raw),
            "swap_out_pages": swapped,
            **{k: host[k] for k in keep},
            "gpu": raw["gpu"],
            "gpu_reason": raw["gpu_reason"],
        }

    def _external(self, host_pct: float | None, raw: dict[str, Any]) -> float | None:
        """Everyone else's CPU: the whole server minus every lab container."""
        if host_pct is None or self._last is None:
            return None
        elapsed = (raw["monotonic_ns"] - self._last["monotonic_ns"]) / 1e9
        cores = [
            _rate(self._last["containers"][name], now, "cpu_usec", elapsed * 1e6)
            for name, now in raw["containers"].items()
        ]
        lab_pct = 100 * sum(c for c in cores if c is not None) / (os.cpu_count() or 1)
        return max(0.0, host_pct - lab_pct)


def _rate(before: dict | None, now: dict | None, key: str, elapsed: float) -> float | None:
    if not before or not now or now[key] is None or before[key] is None or elapsed <= 0:
        return None
    grown = now[key] - before[key]
    return (grown if grown >= 0 else now[key]) / elapsed  # negative means the broker restarted


def _window(values: np.ndarray) -> dict[str, float | int | None]:
    if not len(values):
        return {"count": 0, "p50": None, "p95": None, "p99": None}
    p50, p95, p99 = np.percentile(values / MS, [50, 95, 99])
    return {"count": len(values), "p50": float(p50), "p95": float(p95), "p99": float(p99)}
