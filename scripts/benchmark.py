"""Runs formal presets one after another and reports each. Stops if a level does not complete.

Usage: python scripts/benchmark.py trial RATE | python scripts/benchmark.py PAIRS LEVEL[:RATE] ...
"""

from __future__ import annotations

import sys

from smoke import client, report, run_request

TRIAL_SECONDS = 20


def level_request(presets: dict[str, dict], level: str, pairs: int) -> dict:
    """`level` is a preset, or a preset at another rate for the same length: high:5000."""
    key, _, rate = level.partition(":")
    request = {**presets[key], "repetitions": pairs}
    if rate:
        config = request["config"]
        seconds = config["events"] / config["rate"]
        request["config"] = {**config, "rate": int(rate), "events": int(int(rate) * seconds)}
        request["name"] = f"Benchmark at {int(rate):,} per second"
    return request


def trial_request(presets: dict[str, dict], rate: int) -> dict:
    """A short look at whether the brokers, and our own programs, keep up at a rate."""
    high = presets["high"]
    short = {"rate": rate, "events": rate * TRIAL_SECONDS, "warmup_s": 10, "idle_s": 10}
    short |= {"cooldown_s": 10, "cleanup_s": 15}
    return {
        **high,
        "name": f"Trial at {rate:,} per second",
        "preset": "custom",
        "repetitions": 1,
        "config": {**high["config"], **short},
    }


def main() -> None:
    api = client()
    presets = {p["key"]: p["request"] for p in api.get("/api/presets").json()}
    if sys.argv[1] == "trial":
        requests = [trial_request(presets, int(sys.argv[2]))]
    else:
        requests = [level_request(presets, level, int(sys.argv[1])) for level in sys.argv[2:]]
    for request in requests:
        print(f"== {request['name']}", flush=True)
        if not report(run_request(api, request)):
            sys.exit("Stopped: this level did not complete cleanly")
    print("ALL LEVELS DONE")


if __name__ == "__main__":
    main()
