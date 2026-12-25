"""What a client process needs to know about its trial, and where the evidence lives."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path

from brokerbench.core.models import Broker, RunConfig, Service

RESULTS = Path(os.environ.get("BB_RESULTS", "/results"))


def trial_path(trial_id: str) -> Path:
    return RESULTS / "trials" / trial_id


@dataclass(frozen=True, slots=True)
class Trial:
    id: str
    broker: Broker
    config: RunConfig

    @property
    def dir(self) -> Path:
        return trial_path(self.id)

    @property
    def topic(self) -> str:
        """Kafka topic and RabbitMQ exchange name, unique to this trial."""
        return f"bb.{self.id}.orders"

    def subscription(self, service: Service) -> str:
        """Kafka consumer group and RabbitMQ queue name."""
        return f"bb.{self.id}.{service.label}"

    def dead_letter(self, service: Service) -> str:
        return f"{self.subscription(service)}.dead"

    def save(self) -> None:
        self.dir.mkdir(parents=True)
        document = {"id": self.id, "broker": self.broker, "config": self.config.model_dump()}
        (self.dir / "trial.json").write_text(json.dumps(document, indent=2))

    @staticmethod
    def load(trial_id: str) -> Trial:
        doc = json.loads((trial_path(trial_id) / "trial.json").read_text())
        return Trial(doc["id"], Broker(doc["broker"]), RunConfig(**doc["config"]))


def rabbitmq_url() -> str:
    user, password = os.environ["RABBITMQ_USER"], os.environ["RABBITMQ_PASSWORD"]
    return f"amqp://{user}:{password}@rabbitmq:5672/?heartbeat=30"


KAFKA_BOOTSTRAP = "kafka:9092"
