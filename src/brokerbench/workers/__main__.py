"""Usage: python -m brokerbench.workers TRIAL_ID SERVICE WORKER_INDEX"""

from __future__ import annotations

import asyncio
import sys

from brokerbench.core.models import Broker, Service
from brokerbench.core.trial import Trial
from brokerbench.workers.kafka_worker import KafkaWorker
from brokerbench.workers.rabbit_worker import RabbitWorker


def main() -> None:
    trial = Trial.load(sys.argv[1])
    service, worker = Service(int(sys.argv[2])), int(sys.argv[3])
    if trial.broker is Broker.KAFKA:
        KafkaWorker(trial, service, worker).run()
    else:
        asyncio.run(RabbitWorker(trial, service, worker).run())


if __name__ == "__main__":
    main()
