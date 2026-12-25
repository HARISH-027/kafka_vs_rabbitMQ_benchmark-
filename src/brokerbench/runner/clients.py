"""Talks to the process supervisors in the generator and worker containers."""

from __future__ import annotations

import json
from typing import Any

import httpx

from brokerbench.core.models import SERVICES, Broker
from brokerbench.core.trial import Trial


class ClientFleet:
    """The generator and worker processes of one trial."""

    def __init__(self, trial: Trial) -> None:
        self._trial = trial
        self._http = {
            role: httpx.AsyncClient(base_url=f"http://{role}:8100", timeout=15)
            for role in ("generator", "workers")
        }

    async def _start(self, role: str, args: list[list[int]], restart: bool) -> None:
        body = {"trial": self._trial.id, "args": args, "restart": restart}
        (await self._http[role].post("/trials", json=body)).raise_for_status()

    async def start_workers(self) -> None:
        count = self._trial.config.workers_per_service
        args = [[s.value, w] for s in SERVICES for w in range(count)]
        await self._start("workers", args, restart=True)

    async def start_generators(self) -> None:
        args = [[p] for p in range(self._trial.config.producers)]
        await self._start("generator", args, restart=False)

    async def running(self, role: str) -> int:
        response = await self._http[role].get(f"/trials/{self._trial.id}")
        return response.json()["running"]

    async def stop(self) -> None:
        for client in self._http.values():
            await client.delete(f"/trials/{self._trial.id}")
            await client.aclose()

    def worker_states(self) -> dict[str, dict[str, Any]]:
        """Last reported state per worker, e.g. its assigned Kafka partitions."""
        states = {}
        for service in SERVICES:
            for worker in range(self._trial.config.workers_per_service):
                name = f"{service.label}-{worker}"
                try:
                    text = (self._trial.dir / "state" / f"{name}.json").read_text()
                    states[name] = json.loads(text)
                except (FileNotFoundError, json.JSONDecodeError):
                    continue  # not started yet, or caught mid-write
        return states

    def workers_ready(self) -> bool:
        states = self.worker_states()
        if len(states) < len(SERVICES) * self._trial.config.workers_per_service:
            return False
        if self._trial.broker is Broker.RABBITMQ:
            return True
        assigned = sum(len(s["partitions"]) for s in states.values())
        return assigned == len(SERVICES) * self._trial.config.partitions

    def generator_marks(self, state: str) -> list[dict[str, str]]:
        files = sorted((self._trial.dir / "state").glob(f"generator-*.{state}.json"))
        return [json.loads(f.read_text() or "{}") for f in files]
