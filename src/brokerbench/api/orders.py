"""Full story of one order, rebuilt from the ledger. Every order is traceable, not a sample."""

from __future__ import annotations

import hashlib
import json
from typing import Any

import numpy as np

from brokerbench.core.ledger import ACK, RECORD, Outcome, PublishLog, PublishStatus
from brokerbench.core.models import SERVICES, Broker, Service
from brokerbench.core.payload import JSON_MIN_BYTES, PayloadFactory
from brokerbench.core.trial import Trial


def order_story(trial: Trial, position: int) -> dict[str, Any]:
    """`position` is 1-based among the measured orders."""
    cfg = trial.config
    seq = cfg.warmup_events + position - 1
    publish = PublishLog(trial.dir, "r")
    sent = int(publish.sent[seq])
    control = json.loads((trial.dir / "control.json").read_text())
    due = control["phase_start_ns"].get("load", 0) + int(publish.sched[seq])
    confirmed = int(publish.confirmed[seq])

    def since_sent(moment: int) -> float | None:
        return (moment - sent) / 1e6 if moment and sent else None

    factory = PayloadFactory(cfg.seed, cfg.payload_bytes, cfg.events_per_order)
    body = factory.build(seq)
    order = factory.order(seq)
    return {
        "trial": trial.id,
        "broker": trial.broker,
        "position": position,
        "seq": seq,
        "event_id": order.event_id,
        "order_id": order.order_id,
        "payload": _preview(body),
        "payload_bytes": len(body),
        "sha256": hashlib.sha256(body).hexdigest(),
        "status": PublishStatus(int(publish.status[seq])).name.lower(),
        "times": {
            "due": since_sent(due),
            "sent": 0 if sent else None,
            "confirmed": since_sent(confirmed),
        },
        "services": [_branch(trial, s, seq, since_sent) for s in SERVICES],
    }


def _preview(body: bytes) -> dict[str, Any] | str:
    if len(body) < JSON_MIN_BYTES:
        return f"binary, {len(body)} bytes: {body[:32].hex()}..."
    document = json.loads(body)
    document["pad"] = f"{document['pad'][:24]}... ({len(document['pad'])} characters)"
    return document


def _branch(trial: Trial, service: Service, seq: int, since_sent: Any) -> dict[str, Any]:
    attempts = []
    for path in sorted((trial.dir / "ledger").glob(f"{service.label}-*.rec")):
        if path.stat().st_size < RECORD.itemsize:
            continue
        records = np.memmap(path, RECORD, "r", shape=(path.stat().st_size // RECORD.itemsize,))
        for row in records[records["seq"] == seq]:
            attempts.append(
                {
                    "worker": int(row["worker"]),
                    "attempt": int(row["attempt"]),
                    "outcome": Outcome(int(row["outcome"])).name.lower(),
                    "redelivered": bool(row["redelivered"]),
                    "corrupt": bool(row["corrupt"]),
                    "partition": int(row["partition"]) if row["partition"] >= 0 else None,
                    "offset": int(row["offset"]),
                    "received": since_sent(int(row["received"])),
                    "started": since_sent(int(row["started"])),
                    "done": since_sent(int(row["done"])),
                }
            )
    attempts.sort(key=lambda a: a["done"] or 0)
    return {
        "service": service.label,
        "attempts": attempts,
        "acknowledged": since_sent(_acknowledged(trial, service, seq, attempts)),
    }


def _acknowledged(trial: Trial, service: Service, seq: int, attempts: list[dict[str, Any]]) -> int:
    """RabbitMQ: when this message's ack was sent. Kafka: first commit covering its offset."""
    if not attempts:
        return 0
    last = attempts[-1]
    path = trial.dir / "ledger" / f"{service.label}-{last['worker']}.ack"
    if not path.exists() or path.stat().st_size < ACK.itemsize:
        return 0
    acks = np.fromfile(path, ACK, path.stat().st_size // ACK.itemsize)
    if trial.broker is Broker.KAFKA:
        found = acks[(acks["partition"] == last["partition"]) & (acks["offset"] > last["offset"])]
    else:
        found = acks[acks["seq"] == seq]
    return int(found["at"].min()) if len(found) else 0
