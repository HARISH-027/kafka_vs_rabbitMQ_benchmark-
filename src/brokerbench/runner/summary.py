"""Computes every metric in the dictionary for one finished trial.

A metric is always either a number or a reason why there is none.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from itertools import pairwise
from typing import Any

import numpy as np

from brokerbench.core.ledger import PublishLog, PublishStatus
from brokerbench.core.metrics import METRIC_BY_KEY, METRICS
from brokerbench.core.models import SERVICES, Broker, Service
from brokerbench.core.reconcile import NEVER, Reconciliation, ServiceView, reconcile, view_service
from brokerbench.core.stats import (
    MS,
    counter_delta,
    histogram,
    latency_summary,
    median_iqr,
    ratio,
    time_weighted_mean,
)
from brokerbench.core.trial import Trial

GIB = 1 << 30
MIB = 1 << 20
MILLION = 1_000_000
SLO_WINDOWS = 3
SLO_WINDOW_S = 60
PROBE_DEADLINE_NS = 1_000_000_000
LATE_LIMIT_MS = 100
CLIENT_CPU_LIMIT_PCT = 85
HOST_CPU_SWING_PCT = 15
SMOOTH_SAMPLES = 10  # 5 seconds at two samples a second

Event = dict[str, Any]


class MetricSet:
    """Collects values and reasons, and rejects keys that are not in the dictionary."""

    def __init__(self) -> None:
        self._values: dict[str, dict[str, Any]] = {}

    def set(self, key: str, value: float | None, reason: str = "no reading available") -> None:
        if key not in METRIC_BY_KEY:
            raise KeyError(key)
        number = None if value is None else float(value)
        self._values[key] = {"value": number, "reason": reason if number is None else None}

    def value(self, key: str) -> float | None:
        return self._values[key]["value"]

    def complete(self) -> dict[str, dict[str, Any]]:
        missing = [m.key for m in METRICS if m.key not in self._values]
        if missing:
            raise ValueError(f"summary did not cover: {missing}")
        return self._values


@dataclass(slots=True)
class Timeline:
    """Telemetry samples, addressable by phase and by dotted field path."""

    events: list[Event]

    def samples(self, *phases: str) -> list[Event]:
        return [
            e for e in self.events if e["kind"] == "sample" and (not phases or e["phase"] in phases)
        ]

    def column(self, path: str, *phases: str) -> tuple[list[float], list[float | None]]:
        rows = self.samples(*phases)
        return [r["mono_ns"] / 1e9 for r in rows], [dig(r["data"], path) for r in rows]

    def values(self, path: str, *phases: str) -> list[float]:
        return [v for v in self.column(path, *phases)[1] if v is not None]

    def mean(self, path: str, *phases: str) -> float | None:
        return time_weighted_mean(*self.column(path, *phases))

    def peak(self, path: str, *phases: str) -> float | None:
        return max(self.values(path, *phases), default=None)

    def growth(self, path: str, *phases: str) -> tuple[float | None, float]:
        """(counter increase, seconds covered)."""
        times, values = self.column(path, *phases)
        known = [t for t, v in zip(times, values, strict=True) if v is not None]
        return counter_delta(values), known[-1] - known[0] if len(known) > 1 else 0

    def phase_start(self, name: str) -> float | None:
        for event in self.events:
            if event["kind"] == "phase" and event["data"]["name"] == name:
                return event["mono_ns"] / 1e9
        return None

    def of_kind(self, kind: str) -> list[Event]:
        return [e for e in self.events if e["kind"] == kind]


def dig(data: Any, path: str) -> Any:
    for part in path.split("."):
        if data is None:
            return None
        data = data.get(part)
    return data


WORK = ("load", "drain")  # broker cost is measured from first order to last completion


class Summary:
    def __init__(self, trial: Trial) -> None:
        self._trial = trial
        cfg = trial.config
        self._first, self._total = cfg.warmup_events, cfg.total_events
        text = (trial.dir / "telemetry.jsonl").read_text()
        self._timeline = Timeline([json.loads(line) for line in text.splitlines()])
        self._publish = PublishLog(trial.dir, "r")
        self._views: dict[Service, ServiceView] = {
            s: view_service(trial.dir, s, self._first, self._total, cfg.events_per_order)
            for s in SERVICES
        }
        self._counts: Reconciliation = reconcile(
            self._publish, self._views, self._first, self._total
        )
        window = slice(self._first, self._total)
        self._sent = np.asarray(self._publish.sent[window])
        self._confirmed_at = np.asarray(self._publish.confirmed[window])
        self._was_confirmed = np.asarray(self._publish.status[window]) == PublishStatus.CONFIRMED
        load = self._timeline.of_kind("load_started")
        self._load_start = load[0]["data"]["t0_ns"] if load else 0
        self._due = np.asarray(self._publish.sched[window]) + self._load_start
        done = np.stack([self._views[s].done[window] for s in SERVICES])
        self._order_done = done.max(axis=0)
        self._is_full = self._order_done != NEVER
        self._last_done = int(done[done != NEVER].max()) if (done != NEVER).any() else 0
        self.metrics = MetricSet()
        self.latency: dict[str, dict[str, Any]] = {}

    def build(self) -> dict[str, Any]:
        self._performance()
        self._latencies()
        self._cpu()
        self._memory()
        self._runtime()
        self._disk()
        self._reliability()
        self._recovery()
        self._workers()
        self._network()
        self._efficiency()
        self._host()
        return {
            "metrics": self.metrics.complete(),
            "latency": self.latency,
            "services": self._service_table(),
            "reconciliation": self._counts.as_dict(),
            "slo": self._slo(),
            "stages": self._stages(),
            "phases": self._phases(),
            "flags": self._flags(),
        }

    # Performance -------------------------------------------------------------------------

    def _performance(self) -> None:
        m, c, cfg = self.metrics, self._counts, self._trial.config
        sent = self._sent[self._sent > 0]
        first_sent = int(sent.min()) if len(sent) else 0
        last_confirmed = int(self._confirmed_at.max()) if self._was_confirmed.any() else 0
        load = (last_confirmed - first_sent) / 1e9 if last_confirmed else None
        execution = (max(self._last_done, last_confirmed) - first_sent) / 1e9 if load else None
        planned = cfg.planned_load_s
        m.set("offered_rate", ratio(cfg.events, planned), "maximum-speed run has no planned rate")
        m.set("attempted_rate", ratio(c.attempted, load))
        m.set("confirmed_rate", ratio(c.confirmed, load))
        m.set("delivery_rate", ratio(c.deliveries, execution))
        m.set("completion_rate", ratio(c.unique_completions, execution))
        m.set("full_order_rate", ratio(c.full_orders, execution))
        m.set("execution_s", execution)
        m.set("load_s", load)
        m.set("drain_s", max(0, self._last_done - last_confirmed) / 1e9 if load else None)
        events = self._timeline.events
        m.set("wall_s", (events[-1]["mono_ns"] - events[0]["mono_ns"]) / 1e9)
        late = (self._sent - self._due)[self._sent > 0]
        m.set(
            "generator_late_p99",
            None if cfg.rate is None or not len(late) else float(np.percentile(late, 99)) / MS,
            "maximum-speed run has no schedule to be late for",
        )
        m.set("sustainable_rate", None, "only a stress experiment can find this")

    def _latencies(self) -> None:
        window = slice(self._first, self._total)
        per_service: dict[str, dict[str, np.ndarray]] = {}
        for service, view in self._views.items():
            ok = view.completed[window]
            sent, done = self._sent[ok], view.done[window][ok]
            received = view.received[window][ok]
            per_service[service.label] = {
                "delivery": received - sent,
                "handler": done - received,
                "completion": done - sent,
            }
        families = {
            name: np.concatenate([v[name] for v in per_service.values()])
            for name in ("delivery", "handler", "completion")
        }
        ok = self._was_confirmed
        families["confirm"] = self._confirmed_at[ok] - self._sent[ok]
        families["order"] = (self._order_done - self._sent)[self._is_full]
        families["scheduled"] = (self._order_done - self._due)[self._is_full]
        for name, values in families.items():
            stats = latency_summary(values)
            for stat in ("mean", "p50", "p95", "p99", "max"):
                self.metrics.set(f"{name}_{stat}", stats[stat], "nothing completed")
            self.latency[name] = {**stats, "histogram": histogram(values)}
        for label, groups in per_service.items():
            self.latency["completion"].setdefault("services", {})[label] = latency_summary(
                groups["completion"]
            )

    # Resources ---------------------------------------------------------------------------

    def _cpu(self) -> None:
        m, t, c = self.metrics, self._timeline, self._counts
        used, seconds = t.growth("broker.total_cpu_usec", *WORK)
        cpu_s = None if used is None else used / 1e6
        limit = t.peak("broker.cpu_limit")
        average, peak = ratio(cpu_s, seconds), t.peak("broker.cpu_cores", *WORK)
        throttled = t.growth("broker.total_throttled_usec", *WORK)[0]
        m.set("cpu_limit", limit, "no CPU limit is set")
        m.set("cpu_avg", average)
        m.set("cpu_peak", peak)
        m.set("cpu_avg_pct", ratio(average, limit, 100))
        m.set("cpu_peak_pct", ratio(peak, limit, 100))
        m.set("cpu_throttled_s", None if throttled is None else throttled / 1e6)
        m.set("cpu_per_million", ratio(cpu_s, c.confirmed, MILLION))
        m.set("cpu_per_million_complete", ratio(cpu_s, c.full_orders, MILLION))

    def _memory(self) -> None:
        m, t = self.metrics, self._timeline
        limit = t.peak("broker.memory_limit")
        idle = median_iqr(t.values("broker.memory", "idle"))["median"]
        average, peak = t.mean("broker.memory", *WORK), t.peak("broker.memory", *WORK)
        inactive = t.mean("broker.inactive_file", *WORK)
        m.set("mem_limit", limit, "no RAM limit is set")
        m.set("mem_idle", idle, "no idle phase in this run")
        m.set("mem_avg", average)
        m.set("mem_peak", peak)
        m.set("mem_growth", None if peak is None or idle is None else peak - idle)
        m.set("mem_avg_pct", ratio(average, limit, 100))
        for name in ("anon", "file", "kernel"):
            m.set(f"mem_{name}", t.mean(f"broker.{name}", *WORK))
        m.set("mem_working", None if average is None or inactive is None else average - inactive)
        for seconds in (0, 30, 60):
            m.set(
                f"mem_after_{seconds}",
                self._memory_after(seconds),
                "cool-down was shorter than this",
            )

    def _memory_after(self, seconds: float) -> float | None:
        start = self._timeline.phase_start("cooldown")
        times, values = self._timeline.column("broker.memory", "cooldown", "cleanup")
        if start is None:
            return None
        target = start + seconds
        near = [
            (abs(t - target), v)
            for t, v in zip(times, values, strict=True)
            if v is not None and abs(t - target) <= 2.5
        ]
        return min(near)[1] if near else None

    def _runtime(self) -> None:
        m, t = self.metrics, self._timeline
        is_kafka = self._trial.broker is Broker.KAFKA
        kafka = {
            "jvm_heap_used": t.peak("runtime.heap_used", *WORK),
            "jvm_heap_committed": t.peak("runtime.heap_committed", *WORK),
            "jvm_heap_max": t.peak("runtime.heap_max", *WORK),
            "jvm_nonheap": t.peak("runtime.nonheap_used", *WORK),
            "jvm_direct": t.peak("runtime.direct_used", *WORK),
            "jvm_gc_count": t.growth("runtime.gc_count", *WORK)[0] if is_kafka else None,
            "jvm_gc_s": t.growth("runtime.gc_seconds", *WORK)[0],
        }
        rabbit: dict[str, float | None] = {
            f"beam_{part}": t.peak(f"runtime.beam_{part}", *WORK)
            for part in ("total", "processes", "binary", "ets", "code", "atom", "other")
        }
        rabbit["alarm_threshold"] = t.peak("runtime.alarm_threshold", *WORK)
        alarms = t.values("runtime.alarm_active", *WORK)
        rabbit["alarm_seen"] = sum(v > 0 for v in alarms) if alarms else None
        for key, value in kafka.items():
            m.set(key, value, "no reading available" if is_kafka else "Kafka only")
        for key, value in rabbit.items():
            m.set(key, value, "RabbitMQ only" if is_kafka else "no reading available")

    def _disk(self) -> None:
        m, t, c = self.metrics, self._timeline, self._counts
        start = median_iqr(t.values("disk.allocated", "idle"))["median"]
        peak = t.peak("disk.allocated", "load", "drain", "cooldown")
        growth = None if start is None or peak is None else max(0.0, peak - start)
        after = t.values("disk.allocated", "cooldown")
        final = t.values("disk.allocated", "cleanup")
        m.set("disk_start", start, "no idle phase in this run")
        m.set("disk_peak", peak)
        m.set("disk_growth", growth)
        m.set("disk_apparent", t.peak("disk.apparent", "load", "drain", "cooldown"))
        m.set("disk_after_drain", after[-1] if after else None, "no cool-down phase in this run")
        m.set("disk_after_cleanup", final[-1] if final else None, "no clean-up phase in this run")
        m.set(
            "reclaim_s",
            self._reclaim_seconds(start, growth),
            "not freed within the observation period",
        )
        for key, field in (
            ("write_mean", "wbytes"),
            ("read_mean", "rbytes"),
            ("write_iops", "wios"),
            ("read_iops", "rios"),
        ):
            m.set(key, ratio(*t.growth(f"broker.total_{field}", *WORK)))
        m.set(
            "write_latency",
            None,
            "the disk is shared, so the delay cannot be attributed to one broker",
        )
        payload = c.confirmed * self._trial.config.payload_bytes
        m.set("storage_amplification", ratio(growth, payload))

    def _reclaim_seconds(self, start: float | None, growth: float | None) -> float | None:
        """Kafka may delete once retention expires; RabbitMQ once the last ack arrives."""
        name = "cleanup" if self._trial.broker is Broker.KAFKA else "cooldown"
        begin = self._timeline.phase_start(name)
        if start is None or not growth or begin is None:
            return None
        times, sizes = self._timeline.column("disk.allocated", "cooldown", "cleanup")
        for when, size in zip(times, sizes, strict=True):
            if when >= begin and size is not None and size <= start + 0.1 * growth:
                return when - begin
        return None

    # Correctness and recovery ------------------------------------------------------------

    def _reliability(self) -> None:
        m, c = self.metrics, self._counts
        for key in (
            "generated",
            "attempted",
            "confirmed",
            "rejected",
            "uncertain",
            "expected_pairs",
            "unique_completions",
            "full_orders",
            "success_pct",
            "full_order_pct",
            "missing_pairs",
            "missing_pct",
            "deliveries",
            "failed_attempts",
            "dead_lettered",
            "duplicate_attempts",
            "duplicate_effects",
            "corrupt",
            "unexpected",
        ):
            m.set(key, getattr(c, key), "nothing was confirmed")
        is_kafka = self._trial.broker is Broker.KAFKA
        m.set(
            "redeliveries", None if is_kafka else c.redeliveries, "Kafka does not flag redeliveries"
        )
        for key in ("receipt_order_violations", "completion_order_violations"):
            m.set(key, getattr(c, key), "each order has a single event, so there is no sequence")
        m.set("pending_peak", self._timeline.peak("counts.pending", *WORK))
        native = [
            sum(v for v in (dig(s["data"], "native.waiting") or {}).values() if v is not None)
            for s in self._timeline.samples(*WORK)
            if dig(s["data"], "native.waiting")
        ]
        m.set("native_peak", max(native, default=None))

    def _recovery(self) -> None:
        m, faults = self.metrics, self._timeline.of_kind("fault")
        no_fault = "no fault was injected"
        start = next((f for f in faults if f["data"]["action"] != "resume"), None)
        m.set(
            "fault_first_s",
            self._first_success_after(start) if start else None,
            no_fault if start is None else "no success after the fault",
        )
        clear, rate = self._backlog_clearance(start, faults) if start else (None, None)
        reason = no_fault if start is None else "backlog did not return to normal"
        m.set("backlog_recovery_s", clear, reason)
        m.set("drain_rate", rate, reason)
        in_time = self._was_confirmed & (self._confirmed_at - self._due <= PROBE_DEADLINE_NS)
        paced = self._trial.config.rate is not None
        m.set(
            "availability_pct",
            ratio(int(in_time.sum()), len(in_time), 100) if paced else None,
            "maximum-speed run has no due times",
        )
        crashes = self._timeline.of_kind("worker_replaced")
        m.set(
            "rebalance_s",
            crashes[0]["data"]["seconds"] if crashes else None,
            "no worker crashed in this run",
        )
        m.set("failover_s", None, "needs a three-node cluster")

    def _first_success_after(self, fault: Event) -> float | None:
        begin = fault["mono_ns"]
        moments = [
            done[(done > begin) & (done != NEVER)].min(initial=NEVER)
            for s in fault["data"]["services"]
            for done in (self._views[Service(s)].done,)
        ]
        first = max(moments, default=NEVER)
        return None if first == NEVER else (int(first) - begin) / 1e9

    def _backlog_clearance(
        self, fault: Event, faults: list[Event]
    ) -> tuple[float | None, float | None]:
        begin = fault["mono_ns"] / 1e9
        fixes = [f["mono_ns"] / 1e9 for f in faults if f["data"]["action"] == "resume"]
        fixed = next((f for f in fixes if f > begin), begin)
        times, pending = self._timeline.column("counts.pending", *WORK)
        rows = [(t, p) for t, p in zip(times, pending, strict=True) if p is not None]
        before = [p for t, p in rows if t <= begin]
        after = [(t, p) for t, p in rows if t >= fixed]
        if not after:
            return None, None
        tolerance = (before[-1] if before else 0) + 0.01 * self._counts.expected_pairs
        worst_time, worst = max(after, key=lambda row: row[1])
        for t, p in after:
            if t >= worst_time and p <= tolerance:
                return t - fixed, ratio(worst - p, t - worst_time)
        return None, None

    # Balance, network, efficiency, host ---------------------------------------------------

    def _workers(self) -> None:
        cfg, m = self._trial.config, self.metrics
        if cfg.workers_per_service == 1:
            for key in ("worker_cv", "worker_max_min"):
                m.set(key, None, "one worker per service, so there is nothing to balance")
        else:
            shares = [
                np.array([v.per_worker.get(w, 0) for w in range(cfg.workers_per_service)], float)
                for v in self._views.values()
            ]
            spreads = [float(s.std() / s.mean()) for s in shares if s.mean() > 0]
            m.set("worker_cv", 100 * float(np.mean(spreads)) if spreads else None)
            ratios = [ratio(s.max(), s.min()) for s in shares]
            known = [r for r in ratios if r is not None]
            m.set(
                "worker_max_min",
                max(known) if len(known) == len(ratios) else None,
                "at least one worker received nothing",
            )
        busy = (
            sum(
                float((v.done[v.completed] - v.received[v.completed]).sum())
                for v in self._views.values()
            )
            / 1e9
        )
        slots = len(SERVICES) * cfg.workers_per_service * cfg.concurrency
        seconds = m.value("execution_s")
        used = ratio(busy, slots * seconds if seconds else None)
        m.set("worker_idle_pct", None if used is None else 100 * max(0.0, 1 - used))

    def _network(self) -> None:
        m, t = self.metrics, self._timeline
        incoming, seconds = t.growth("broker.total_rx_bytes", *WORK)
        outgoing, _ = t.growth("broker.total_tx_bytes", *WORK)
        total = None if incoming is None or outgoing is None else incoming + outgoing
        payload = self._counts.confirmed * self._trial.config.payload_bytes
        copies = 1 + len(SERVICES)
        m.set("net_in", ratio(incoming, seconds))
        m.set("net_out", ratio(outgoing, seconds))
        m.set("net_total", total)
        m.set("net_amplification", ratio(total, payload))
        extra = None if total is None else total - copies * payload
        m.set("net_overhead_pct", ratio(extra, copies * payload, 100))
        m.set("connections", t.peak("runtime.connections", *WORK))
        m.set("replication", None, "needs a three-node cluster")

    def _efficiency(self) -> None:
        m = self.metrics
        memory = m.value("mem_avg")
        gib = None if memory is None else memory / GIB
        for name, rate in (("orders", "full_order_rate"), ("confirmed", "confirmed_rate")):
            m.set(f"{name}_per_core", ratio(m.value(rate), m.value("cpu_avg")))
            m.set(f"{name}_per_gib", ratio(m.value(rate), gib))

    def _host(self) -> None:
        m, t = self.metrics, self._timeline
        m.set("host_cpu_pct", t.mean("host.cpu_pct", *WORK))
        m.set("host_ram_min", min(t.values("host.memory_available"), default=None))
        m.set("host_io_pressure", t.peak("host.io_pressure", *WORK))
        free = t.values("host.disk_free")
        m.set("host_disk_free", free[-1] if free else None)
        m.set("gpu_util", t.mean("host.gpu.utilization_pct", *WORK), "GPU reading unavailable")
        gpu = t.mean("host.gpu.memory_used_mib", *WORK)
        m.set("gpu_memory", None if gpu is None else gpu * MIB, "GPU reading unavailable")
        clients = [t.mean(f"clients.{c}.cpu_pct", *WORK) for c in ("generator", "workers")]
        m.set("client_cpu_pct", max((c for c in clients if c is not None), default=None))

    # Structured views --------------------------------------------------------------------

    def _service_table(self) -> list[dict[str, Any]]:
        return [
            {
                "service": s.label,
                "completed": int(v.completed.sum()),
                "deliveries": v.deliveries,
                "failed_attempts": v.failed_attempts,
                "dead_lettered": int(v.dead.sum()),
                "duplicates": v.duplicate_attempts,
                "per_worker": v.per_worker,
            }
            for s, v in self._views.items()
        ]

    def _slo(self) -> dict[str, Any]:
        """Judge the last three equal windows (60 s each when the load is long enough)."""
        cfg, slo = self._trial.config, self._trial.config.slo
        load = self.metrics.value("load_s")
        if cfg.rate is None or cfg.spike or not load:
            return {
                "verdict": "not_applicable",
                "windows": [],
                "reasons": ["Targets apply to steady fixed-rate runs only"],
            }
        width = min(SLO_WINDOW_S, load / SLO_WINDOWS)
        end = self._load_start + int(load * 1e9)
        windows, reasons = [], []
        for number in range(SLO_WINDOWS):
            stop = end - int((SLO_WINDOWS - 1 - number) * width * 1e9)
            window = self._slo_window(stop - int(width * 1e9), stop)
            windows.append(window)
            if (window["rate_pct"] or 0) < slo.min_rate_pct:
                reasons.append(f"Window {number + 1}: rate {window['rate_pct'] or 0:.1f}% of plan")
            if window["p99_ms"] is None or window["p99_ms"] > slo.max_p99_ms:
                reasons.append(f"Window {number + 1}: P99 above {slo.max_p99_ms:g} ms")
            if window["backlog_growth_pct"] > slo.max_backlog_growth_pct:
                reasons.append(f"Window {number + 1}: backlog kept growing")
        if self._counts.missing_pairs:
            reasons.append(f"{self._counts.missing_pairs} accepted tasks never finished")
        return {
            "verdict": "fail" if reasons else "pass",
            "windows": windows,
            "reasons": reasons,
            "window_s": width,
        }

    def _slo_window(self, start: int, stop: int) -> dict[str, Any]:
        due = (self._due >= start) & (self._due < stop)
        confirmed = int(
            np.sum(
                self._was_confirmed & (self._confirmed_at >= start) & (self._confirmed_at < stop)
            )
        )
        full = due & self._is_full
        latencies = latency_summary((self._order_done - self._sent)[full])
        expected = int(due.sum()) * len(SERVICES)
        growth = self._pending_at(stop) - self._pending_at(start)
        return {
            "rate_pct": ratio(confirmed, int(due.sum()), 100),
            "p99_ms": latencies["p99"],
            "backlog_growth_pct": max(0.0, ratio(growth, expected, 100) or 0.0),
        }

    def _pending_at(self, moment: int) -> int:
        confirmed = int(np.sum(self._was_confirmed & (self._confirmed_at <= moment)))
        finished = sum(int(np.sum(v.done <= moment)) for v in self._views.values())
        return max(0, confirmed * len(SERVICES) - finished)

    def _stages(self) -> list[dict[str, Any]]:
        """Snapshots for the "what is kept where" story, taken from real samples."""
        samples = self._timeline.samples("idle", "load", "drain", "cooldown", "cleanup")
        by_phase = {
            p: [s for s in samples if s["phase"] == p]
            for p in ("idle", "load", "drain", "cooldown", "cleanup")
        }
        work = by_phase["load"] + by_phase["drain"]
        fullest = max(work, key=lambda s: dig(s["data"], "counts.pending") or 0, default=None)
        half = self._counts.expected_pairs / 2
        mid = next(
            (s for s in work if (dig(s["data"], "counts.unique_completions") or 0) >= half), None
        )
        picks = {
            "Before publishing": by_phase["idle"][-1] if by_phase["idle"] else None,
            "Largest backlog": fullest,
            "Half the work done": mid,
            "All work finished": by_phase["cooldown"][0] if by_phase["cooldown"] else None,
            "After clean-up": by_phase["cleanup"][-1] if by_phase["cleanup"] else None,
        }
        return [
            {
                "stage": name,
                "mono_ns": s["mono_ns"],
                "at": s["timestamp_utc"],
                "memory": dig(s["data"], "broker.memory"),
                "disk": dig(s["data"], "disk.allocated"),
                "pending": dig(s["data"], "counts.pending"),
                "retained": dig(s["data"], "native.retained"),
            }
            for name, s in picks.items()
            if s is not None
        ]

    def _phases(self) -> list[dict[str, Any]]:
        marks = self._timeline.of_kind("phase")
        last = self._timeline.events[-1]["mono_ns"]
        ends = [m["mono_ns"] for m in marks[1:]] + [last]
        return [
            {
                "name": m["data"]["name"],
                "start_ns": m["mono_ns"],
                "seconds": (end - m["mono_ns"]) / 1e9,
            }
            for m, end in zip(marks, ends, strict=True)
        ]

    def _flags(self) -> list[dict[str, str]]:
        """Reasons to doubt the numbers. "invalid" excludes the trial from comparisons."""
        c, m, flags = self._counts, self.metrics, []

        def flag(level: str, code: str, text: str) -> None:
            flags.append({"level": level, "code": code, "text": text})

        if c.not_attempted:
            flag("invalid", "early_stop", f"{c.not_attempted:,} planned orders were never sent")
        if c.missing_pairs:
            flag("invalid", "missing", f"{c.missing_pairs:,} accepted tasks have no result")
        if c.corrupt or c.unexpected:
            flag("invalid", "corrupt", "Damaged or unknown messages were received")
        if c.uncertain or c.rejected:
            flag("warning", "unconfirmed", f"{c.uncertain + c.rejected:,} orders not accepted")
        late, client = m.value("generator_late_p99"), m.value("client_cpu_pct")
        if (late or 0) > LATE_LIMIT_MS or (client or 0) > CLIENT_CPU_LIMIT_PCT:
            flag(
                "warning",
                "client_limited",
                "Our test programs were at their limit, so the broker may be capable of more",
            )
        if (m.value("cpu_throttled_s") or 0) > 0.05 * (m.value("execution_s") or 1):
            flag("warning", "throttled", "The broker was held back by its CPU limit")
        gaps = self._telemetry_gaps()
        if gaps:
            flag("warning", "gaps", f"{gaps} telemetry samples were late or missing")
        host = self._timeline.values("host.external_cpu_pct", "idle", *WORK)
        if len(host) >= SMOOTH_SAMPLES:
            # Averaged over a few seconds: brief blips are normal on a shared server.
            smooth = np.convolve(host, np.ones(SMOOTH_SAMPLES) / SMOOTH_SAMPLES, "valid")
            if np.ptp(smooth) > HOST_CPU_SWING_PCT:
                flag("warning", "contention", "Other work on the server changed during the run")
        return flags

    def _telemetry_gaps(self) -> int:
        times = [s["mono_ns"] / 1e9 for s in self._timeline.samples(*WORK)]
        steps = [b - a for a, b in pairwise(times)]
        if not steps:
            return 0
        return sum(step > 3 * float(np.median(steps)) for step in steps)
