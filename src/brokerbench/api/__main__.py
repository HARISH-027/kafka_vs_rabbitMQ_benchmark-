"""The gateway: serves the dashboard, the read API and the live stream on one origin."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Annotated, Any

import httpx
import uvicorn
from fastapi import APIRouter, Depends, FastAPI, HTTPException, Response, WebSocket
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel
from starlette.websockets import WebSocketDisconnect

from brokerbench import __version__
from brokerbench.api.exports import EXPORTERS
from brokerbench.api.exports.tables import comparisons
from brokerbench.api.live import TelemetryTail, follow
from brokerbench.api.orders import order_story
from brokerbench.api.security import is_signed_in, require_session, same_origin, sign_in
from brokerbench.core.metrics import METRICS
from brokerbench.core.models import ActionRequest, Broker, ExperimentRequest
from brokerbench.core.presets import PRESETS, estimate, heavy_runs_allowed
from brokerbench.core.store import Store
from brokerbench.core.trial import RESULTS, Trial

STATIC = Path("/app/static")
_TRIAL_ID = re.compile(r"^[a-z0-9-]{1,64}$")

store = Store(RESULTS)
runner = httpx.AsyncClient(base_url="http://runner:8200", timeout=20)
public = APIRouter(prefix="/api")
private = APIRouter(prefix="/api", dependencies=[Depends(require_session)])


class SignIn(BaseModel):
    token: str


async def _runner(method: str, path: str, **options: Any) -> Any:
    try:
        response = await runner.request(method, path, **options)
    except httpx.HTTPError as error:
        raise HTTPException(503, "The benchmark runner is not reachable") from error
    if response.is_error:
        detail = response.json().get("detail", "The runner refused the request")
        raise HTTPException(response.status_code, detail)
    return response.json()


def _experiment(experiment_id: str) -> dict[str, Any]:
    found = store.experiment(experiment_id)
    if found is None:
        raise HTTPException(404, "No such run")
    return found


def _known_trial(trial_id: str) -> str:
    if not _TRIAL_ID.match(trial_id) or store.trial(trial_id) is None:
        raise HTTPException(404, "No such trial")
    return trial_id


KnownTrial = Annotated[str, Depends(_known_trial)]


@public.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok", "version": __version__}


@public.post("/session")
def open_session(body: SignIn, response: Response) -> dict[str, bool]:
    sign_in(response, body.token)
    return {"ok": True}


@private.get("/capabilities")
def capabilities() -> dict[str, Any]:
    return {
        "version": __version__,
        "heavy_allowed": heavy_runs_allowed(),
        "high_availability": False,
        "gpu_access": False,
        "metrics": [m.as_dict() for m in METRICS],
        "config_schema": ExperimentRequest.model_json_schema(),
    }


@private.get("/presets")
def presets() -> list[dict[str, Any]]:
    return [
        {
            "key": p.key,
            "title": p.title,
            "purpose": p.purpose,
            "group": p.group,
            "request": p.request.model_dump(mode="json"),
            "estimate": estimate(p.request),
        }
        for p in PRESETS
    ]


@private.get("/state")
async def state() -> dict[str, Any]:
    return await _runner("GET", "/state")


@private.get("/host")
async def host() -> dict[str, Any]:
    return await _runner("GET", "/host")


@private.post("/runs/validate")
def validate(request: ExperimentRequest) -> dict[str, Any]:
    return estimate(request)


@private.post("/runs")
async def start(request: ExperimentRequest) -> dict[str, str]:
    if problems := estimate(request)["problems"]:
        raise HTTPException(409, ". ".join(problems))
    return await _runner("POST", "/experiments", json=request.model_dump(mode="json"))


@private.post("/runs/{experiment_id}/brokers/{broker}")
async def run_other_broker(experiment_id: str, broker: Broker) -> dict[str, str]:
    """Run one more broker with exactly the settings already stored for this experiment."""
    request = ExperimentRequest(**_experiment(experiment_id)["request"])
    single = request.model_copy(update={"brokers": [broker]})
    if problems := estimate(single)["problems"]:
        raise HTTPException(409, ". ".join(problems))
    return await _runner(
        "POST",
        "/experiments",
        json=single.model_dump(mode="json"),
        params={"extend": experiment_id},
    )


@private.post("/cancel")
async def cancel() -> dict[str, bool]:
    return await _runner("POST", "/cancel")


@private.get("/runs")
def runs() -> list[dict[str, Any]]:
    return store.experiments()


@private.get("/runs/{experiment_id}")
def run(experiment_id: str) -> dict[str, Any]:
    experiment = _experiment(experiment_id)
    return {**experiment, "comparisons": comparisons(experiment)}


@private.get("/runs/{experiment_id}/exports/{kind}")
def export(experiment_id: str, kind: str) -> Response:
    if kind not in EXPORTERS:
        raise HTTPException(404, "Unknown export format")
    media, build = EXPORTERS[kind]
    name = f"brokerbench-{experiment_id}.{kind}"
    return Response(
        build(_experiment(experiment_id)),
        media_type=media,
        headers={"Content-Disposition": f'attachment; filename="{name}"'},
    )


@private.get("/trials/{trial_id}/telemetry")
def telemetry(trial_id: KnownTrial) -> list[dict[str, Any]]:
    tail, events = TelemetryTail(trial_id), []
    while batch := tail.read():
        events += batch
    return events


@private.get("/trials/{trial_id}/orders/{position}")
def order(trial_id: KnownTrial, position: int) -> dict[str, Any]:
    trial = Trial.load(trial_id)
    if not 1 <= position <= trial.config.events:
        raise HTTPException(404, f"This run has orders 1 to {trial.config.events:,}")
    return order_story(trial, position)


@private.post("/trials/{trial_id}/actions")
async def act(trial_id: KnownTrial, action: ActionRequest) -> dict[str, bool]:
    return await _runner("POST", f"/trials/{trial_id}/actions", json=action.model_dump(mode="json"))


def create_app() -> FastAPI:
    app = FastAPI(
        title="BrokerBench",
        version=__version__,
        docs_url="/api/docs",
        openapi_url="/api/openapi.json",
        redoc_url=None,
    )
    app.include_router(public)
    app.include_router(private)

    @app.websocket("/ws/trials/{trial_id}")
    async def live(socket: WebSocket, trial_id: str, after: int = -1) -> None:
        if not (is_signed_in(socket) and same_origin(socket) and _TRIAL_ID.match(trial_id)):
            await socket.close(4401)
            return
        await socket.accept()
        try:
            async for batch in follow(trial_id, after):
                await socket.send_json(batch)
            await socket.close()
        except WebSocketDisconnect:
            return

    if STATIC.exists():
        app.mount("/assets", StaticFiles(directory=STATIC / "assets"))

        @app.get("/{path:path}", include_in_schema=False)
        def page(path: str) -> FileResponse:
            if path.startswith(("api/", "ws/")):
                raise HTTPException(404)
            return FileResponse(STATIC / "index.html")

    return app


if __name__ == "__main__":
    uvicorn.run(create_app(), host="0.0.0.0", port=8000, log_level="warning")
