"""Shows how fast the order generator can go with no broker attached (about 20 seconds).

Usage: docker compose exec -T generator python - < scripts/generator_capacity.py
A benchmark rate is only fair if the generator itself can keep up with it easily.
"""

import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np

import brokerbench.core.trial as trial_module
from brokerbench.core.control import Control
from brokerbench.core.ledger import PublishLog
from brokerbench.core.models import Broker
from brokerbench.core.presets import PRESETS
from brokerbench.core.schedule import arrival_offsets_ns
from brokerbench.core.trial import Trial

SECONDS = 15

config = next(p for p in PRESETS if p.key == "high").request.config
config = config.model_copy(update={"events": int(config.rate * SECONDS), "warmup_s": 0})
with tempfile.TemporaryDirectory() as folder:
    trial_module.RESULTS = Path(folder)
    trial = Trial("capacity", Broker.KAFKA, config)
    trial.save()
    (trial.dir / "state").mkdir()
    PublishLog.create(trial.dir, arrival_offsets_ns(config.events, config.rate))
    control = Control()
    start = control.phase_start_ns["load"] = time.monotonic_ns() + 3_000_000_000
    control.save(trial.dir)
    commands = [
        [sys.executable, "-m", "brokerbench.workload.generator", trial.id, str(i), "--sink"]
        for i in range(config.producers)
    ]
    environment = {**os.environ, "BB_RESULTS": folder}
    for process in [subprocess.Popen(c, env=environment) for c in commands]:
        process.wait(60)
    log = PublishLog(trial.dir)
    late = (np.asarray(log.sent) - start - np.asarray(log.sched)) / 1e6
    span = (np.asarray(log.sent).max() - start) / 1e9
    print(f"planned {config.rate:,.0f}/s with {config.producers} producers")
    print(f"sent {len(late) / span:,.0f}/s, lateness P99 {np.percentile(late, 99):.2f} ms")
