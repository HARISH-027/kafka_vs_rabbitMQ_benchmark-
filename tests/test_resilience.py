"""The dashboard can stop, restart or lose its connection without affecting a running test."""

from __future__ import annotations

import json
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest
from websockets.sync.client import connect

pytestmark = pytest.mark.integration
ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "scripts"))


def compose(*args: str) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT, check=True, capture_output=True)


def wait_for_api() -> httpx.Client:
    from smoke import client

    for _ in range(60):
        try:
            return client()
        except httpx.HTTPError:
            time.sleep(1)
    raise TimeoutError("the API did not come back")


def read_stream(api: httpx.Client, trial: str, after: int, events: int) -> list[dict]:
    url = str(api.base_url).replace("http", "ws", 1).rstrip("/")
    cookie = f"brokerbench_session={api.cookies['brokerbench_session']}"
    received: list[dict] = []
    with connect(
        f"{url}/ws/trials/{trial}?after={after}",
        additional_headers={"Cookie": cookie},
        origin=str(api.base_url).rstrip("/"),
        max_size=None,
    ) as socket:
        while len(received) < events:
            message = json.loads(socket.recv(timeout=20))
            batch = message if isinstance(message, list) else message.get("events", [message])
            received += [e for e in batch if "seq" in e]
    return received


def test_dashboard_can_stop_and_reconnect_during_a_run():
    api = wait_for_api()
    preset = next(p for p in api.get("/api/presets").json() if p["key"] == "demo")
    started = api.post("/api/runs", json={**preset["request"], "brokers": ["rabbitmq"]})
    started.raise_for_status()
    run = started.json()["id"]
    trial = f"{run}-00-r"
    file = ROOT / "results/trials" / trial / "telemetry.jsonl"
    while not file.exists() or file.stat().st_size < 20_000:
        time.sleep(0.5)
    before = read_stream(api, trial, 0, 10)

    compose("stop", "api")
    size = file.stat().st_size
    time.sleep(5)
    assert file.stat().st_size > size  # the run kept going without the dashboard
    compose("start", "api")

    api = wait_for_api()
    resume = before[-1]["seq"]
    after = read_stream(api, trial, resume, 10)
    assert [e["seq"] for e in after[:10]] == list(range(resume + 1, resume + 11))

    while (state := api.get(f"/api/runs/{run}").json())["status"] in ("queued", "running"):
        time.sleep(1)
    assert state["status"] == "completed"
    assert state["trials"][0]["summary"]["metrics"]["success_pct"]["value"] == 100


def test_a_cancelled_run_stops_and_says_so():
    api = wait_for_api()
    preset = next(p for p in api.get("/api/presets").json() if p["key"] == "demo")
    run = api.post("/api/runs", json={**preset["request"], "brokers": ["rabbitmq"]}).json()["id"]
    time.sleep(12)
    api.post("/api/cancel").raise_for_status()
    deadline = time.monotonic() + 60
    while api.get("/api/state").json()["experiment"]:
        assert time.monotonic() < deadline
        time.sleep(1)
    assert api.get(f"/api/runs/{run}").json()["status"] == "aborted"
