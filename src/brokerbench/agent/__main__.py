"""Process supervisor inside the generator and worker containers.

Keeps CPU and RAM limits separate for the two client roles while the runner stays in its own
container. Only the two client modules can be started. Usage: python -m brokerbench.agent ROLE
"""

from __future__ import annotations

import asyncio
import sys
from asyncio.subprocess import Process
from contextlib import asynccontextmanager

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

MODULES = {"generator": "brokerbench.workload.generator", "workers": "brokerbench.workers"}
RESTART_DELAY_S = 2


class SpawnRequest(BaseModel):
    trial: str = Field(pattern=r"^[a-z0-9-]{1,64}$")
    args: list[list[int]] = Field(max_length=64, description="Integer arguments, per process")
    restart: bool = False


class Supervisor:
    def __init__(self, module: str) -> None:
        self._module = module
        self._watchers: dict[str, list[asyncio.Task[None]]] = {}
        self._live: dict[str, set[Process]] = {}
        self.restarts: dict[str, int] = {}

    def start(self, request: SpawnRequest) -> None:
        if self._watchers.get(request.trial):
            raise HTTPException(409, "already started")
        self._live[request.trial] = set()
        self.restarts[request.trial] = 0
        self._watchers[request.trial] = [
            asyncio.create_task(self._supervise(request.trial, args, request.restart))
            for args in request.args
        ]

    async def _supervise(self, trial: str, args: list[int], restart: bool) -> None:
        while True:
            process = await asyncio.create_subprocess_exec(
                sys.executable, "-m", self._module, trial, *map(str, args)
            )
            self._live[trial].add(process)
            code = await process.wait()
            self._live[trial].discard(process)
            if code == 0 or not restart:
                return
            self.restarts[trial] += 1
            await asyncio.sleep(RESTART_DELAY_S)

    async def stop(self, trial: str) -> None:
        for task in self._watchers.pop(trial, []):
            task.cancel()
        processes = self._live.pop(trial, set())
        for process in processes:
            process.terminate()
        if processes:
            _, late = await asyncio.wait(
                [asyncio.create_task(p.wait()) for p in processes], timeout=5
            )
            for process in processes if late else ():
                if process.returncode is None:
                    process.kill()

    def running(self, trial: str) -> int:
        return len(self._live.get(trial, ()))


def create_app(role: str) -> FastAPI:
    supervisor = Supervisor(MODULES[role])

    @asynccontextmanager
    async def lifespan(_app: FastAPI):  # type: ignore[no-untyped-def]
        yield
        for trial in list(supervisor.restarts):
            await supervisor.stop(trial)

    app = FastAPI(lifespan=lifespan)

    @app.post("/trials")
    async def start(request: SpawnRequest) -> dict[str, bool]:
        supervisor.start(request)
        return {"ok": True}

    @app.get("/trials/{trial}")
    async def status(trial: str) -> dict[str, int]:
        return {
            "running": supervisor.running(trial),
            "restarts": supervisor.restarts.get(trial, 0),
        }

    @app.delete("/trials/{trial}")
    async def stop(trial: str) -> dict[str, bool]:
        await supervisor.stop(trial)
        return {"ok": True}

    return app


if __name__ == "__main__":
    uvicorn.run(create_app(sys.argv[1]), host="0.0.0.0", port=8100, log_level="warning")
