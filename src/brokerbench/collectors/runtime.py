"""JVM and BEAM internals, read from Prometheus so that each broker is scraped only once."""

from __future__ import annotations

from collections import defaultdict
from typing import Any

import httpx

from brokerbench.core.models import SERVICES, Broker
from brokerbench.core.trial import Trial

PROMETHEUS = "http://prometheus:9090"

Series = dict[str, list[tuple[dict[str, str], float]]]
Reading = dict[str, float | None]

_BEAM_SYSTEM_PARTS = ("binary", "ets", "code", "atom", "other")


class RuntimeCollector:
    def __init__(self) -> None:
        self._http = httpx.AsyncClient(base_url=PROMETHEUS, timeout=2)

    async def _query(self, job: str) -> Series:
        response = await self._http.get("/api/v1/query", params={"query": f'{{job="{job}"}}'})
        response.raise_for_status()
        series: Series = defaultdict(list)
        for item in response.json()["data"]["result"]:
            labels = item["metric"]
            series[labels.get("__name__", "")].append((labels, float(item["value"][1])))
        return series

    async def read(self, broker: Broker) -> Reading:
        if broker is Broker.KAFKA:
            return _kafka(await self._query("kafka"))
        return _rabbitmq(await self._query("rabbitmq"))

    async def queues(self, trial: Trial) -> list[dict[str, Any]]:
        """Ready and unacknowledged messages for each service queue."""
        series = await self._query("rabbitmq_queues")
        by_name = {trial.subscription(s): s.label for s in SERVICES}
        rows = {
            label: {"service": label, "ready": None, "unacked": None} for label in by_name.values()
        }
        for field in ("ready", "unacked"):
            for labels, value in series.get(f"rabbitmq_detailed_queue_messages_{field}", []):
                if (service := by_name.get(labels.get("queue", ""))) is not None:
                    rows[service][field] = value  # type: ignore[assignment]
        return list(rows.values())


def _total(series: Series, name: str, **match: str) -> float | None:
    """Sum of a metric over all label sets that include `match`."""
    values = [value for labels, value in series.get(name, []) if match.items() <= labels.items()]
    return sum(values) if values else None


def _kafka(series: Series) -> Reading:
    return {
        "heap_used": _total(series, "jvm_memory_used_bytes", area="heap"),
        "heap_committed": _total(series, "jvm_memory_committed_bytes", area="heap"),
        "heap_max": _total(series, "jvm_memory_max_bytes", area="heap"),
        "nonheap_used": _total(series, "jvm_memory_used_bytes", area="nonheap"),
        "direct_used": _total(series, "jvm_buffer_pool_used_bytes", pool="direct"),
        "gc_count": _total(series, "jvm_gc_collection_seconds_count"),
        "gc_seconds": _total(series, "jvm_gc_collection_seconds_sum"),
        "connections": _total(series, "bb_kafka_connections"),
        "log_bytes": _total(series, "bb_kafka_log_size_bytes"),
    }


def _rabbitmq(series: Series) -> Reading:
    parts = {
        f"beam_{usage}": _total(series, "erlang_vm_memory_system_bytes", usage=usage)
        for usage in _BEAM_SYSTEM_PARTS
    }
    return {
        "beam_total": _total(series, "erlang_vm_memory_bytes"),
        "beam_processes": _total(series, "erlang_vm_memory_bytes", kind="processes"),
        **parts,
        "alarm_threshold": _total(series, "rabbitmq_resident_memory_limit_bytes"),
        "resident": _total(series, "rabbitmq_process_resident_memory_bytes"),
        "alarm_active": _total(series, "rabbitmq_alarms_memory_used_watermark"),
        "gc_count": _total(series, "erlang_vm_statistics_garbage_collection_number_of_gcs_total"),
        "erlang_processes": _total(series, "erlang_vm_processes"),
        "connections": _total(series, "rabbitmq_connections"),
    }
