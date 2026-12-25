"""The runner service. Independent of the API, so closing the dashboard never stops a run."""

from __future__ import annotations

import faulthandler
import logging

import uvicorn
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from brokerbench.collectors.helper import HelperClient, HelperError
from brokerbench.core.models import ActionRequest, ExperimentRequest
from brokerbench.core.store import Store
from brokerbench.core.trial import RESULTS
from brokerbench.runner.queue import Busy, ExperimentQueue
from brokerbench.runner.safety import Limits, SafetyMonitor


def create_app() -> FastAPI:
    store = Store(RESULTS)
    store.initialise()
    helper = HelperClient()
    queue = ExperimentQueue(store, helper, SafetyMonitor(Limits.from_env()))
    app = FastAPI()

    @app.exception_handler(Busy)
    @app.exception_handler(HelperError)
    @app.exception_handler(ValueError)
    async def refuse(_request: Request, error: Exception) -> JSONResponse:
        return JSONResponse({"detail": str(error)}, status_code=409)

    @app.get("/state")
    async def state() -> dict:
        return queue.state()

    @app.get("/host")
    async def host() -> dict:
        return await helper.sample()

    @app.post("/experiments")
    async def start(request: ExperimentRequest, extend: str | None = None) -> dict[str, str]:
        return {"id": await queue.start(request, extend)}

    @app.post("/cancel")
    async def cancel() -> dict[str, bool]:
        queue.cancel()
        return {"ok": True}

    @app.post("/trials/{trial_id}/actions")
    async def act(trial_id: str, action: ActionRequest) -> dict[str, bool]:
        try:
            await queue.act(trial_id, action)
        except KeyError as error:
            raise HTTPException(409, "That run is not active") from error
        return {"ok": True}

    return app


if __name__ == "__main__":
    faulthandler.enable()  # a crash in native code then prints where it happened
    logging.basicConfig(level=logging.INFO)
    for noisy in ("httpx", "aiormq", "aio_pika"):  # one line per sample, or per readiness probe
        logging.getLogger(noisy).setLevel(logging.CRITICAL)
    uvicorn.run(create_app(), host="0.0.0.0", port=8200, log_level="warning")
