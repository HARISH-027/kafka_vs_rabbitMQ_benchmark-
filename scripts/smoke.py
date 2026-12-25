"""Runs a preset through both real brokers via the public API and checks every order.

Usage: python scripts/smoke.py [preset]   (default: demo)
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent


def client() -> httpx.Client:
    lines = (ROOT / ".env").read_text().splitlines()
    env = dict(line.split("=", 1) for line in lines if "=" in line and line[0] != "#")
    session = httpx.Client(base_url=f"http://127.0.0.1:{env['BB_PORT']}", timeout=60)
    session.post("/api/session", json={"token": env["BB_TOKEN"]}).raise_for_status()
    return session


def chromium() -> str | None:
    """An already installed headless Chromium; None lets Playwright use its own."""
    found = sorted(Path.home().glob(".cache/ms-playwright/chromium_headless_shell-*/*/*shell"))
    return os.environ.get("BB_CHROMIUM") or (str(found[-1]) if found else None)


def run_preset(api: httpx.Client, key: str) -> dict:
    return run_request(
        api, next(p for p in api.get("/api/presets").json() if p["key"] == key)["request"]
    )


def run_request(api: httpx.Client, request: dict) -> dict:
    estimate = api.post("/api/runs/validate", json=request).json()
    response = api.post("/api/runs", json=request)
    if response.is_error:
        sys.exit(f"Not started: {response.json()['detail']}")
    identity = response.json()["id"]
    print(f"{identity}: about {estimate['seconds'] / 60:.0f} min", flush=True)
    while (run := api.get(f"/api/runs/{identity}").json())["status"] in ("queued", "running"):
        time.sleep(2)
    return run


def report(run: dict) -> bool:
    print(f"experiment {run['status']} {run['note'] or ''}")
    passed = run["status"] == "completed" and bool(run["trials"])
    for trial in run["trials"]:
        summary = trial["summary"]
        if not summary:
            print(f"  {trial['broker']}: {trial['status']} {trial['note']}")
            passed = False
            continue
        counts = summary["reconciliation"]
        value = {k: v["value"] for k, v in summary["metrics"].items()}
        settled = counts["unique_completions"] + counts["dead_lettered"]
        good = settled == counts["expected_pairs"] and not counts["duplicate_effects"]
        passed &= good
        print(
            f"  {trial['broker']:<9} {'PASS' if good else 'FAIL'}  confirmed "
            f"{counts['confirmed']:,}  tasks {counts['unique_completions']:,}/"
            f"{counts['expected_pairs']:,}  order P50/P99 {value['order_p50'] or 0:.1f}/"
            f"{value['order_p99'] or 0:.1f} ms  cpu {value['cpu_avg'] or 0:.2f} cores  "
            f"RAM peak {(value['mem_peak'] or 0) / 2**20:,.0f} MiB  "
            f"flags {[f['code'] for f in summary['flags']]}"
        )
    return passed


if __name__ == "__main__":
    sys.exit(0 if report(run_preset(client(), (sys.argv[1:] or ["demo"])[0])) else 1)
