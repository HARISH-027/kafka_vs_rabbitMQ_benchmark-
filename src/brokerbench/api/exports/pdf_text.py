"""The words of the PDF report: the use case, the architecture and the headline."""

from __future__ import annotations

from typing import Any

from brokerbench.api.exports.tables import readable
from brokerbench.core.presets import PRESET_BY_KEY

USE_CASE = (
    "An online shop receives orders. Every order must reach four separate services: <b>Payment</b> "
    "charges the customer, <b>Inventory</b> reserves the stock, <b>Notification</b> tells the "
    "customer, and <b>Analytics</b> records the sale. An order is complete only when all four have "
    "finished.",
    "A message broker sits between the shop and the services. It accepts each order, keeps it safe "
    "and hands it to all four, so that a slow or stopped service does not hold up the shop. This "
    "report compares two brokers doing that job, <b>Apache Kafka</b> and <b>RabbitMQ</b>, with "
    "the same orders and the same limits. The orders and the four services are simulated; the "
    "brokers and all measurements are real.",
)
KAFKA = (
    "Kafka writes each order <b>once</b> to a shared log, split into partitions so that work can "
    "be shared. All four services read that one copy, and each remembers how far it has read. "
    "Finished orders stay until a time limit ends, so they can be read again."
)
RABBITMQ = (
    "RabbitMQ has <b>one queue for each service</b>. The exchange puts every order in all four "
    "queues. A service confirms each order when its work is done, and RabbitMQ then removes it "
    "from that queue."
)
TIME_NOTE = (
    "Each line is one run. 0:00 is the first measured order, and the shaded area is the measured "
    "period. Before it are start-up and warm-up; after it, cool-down and clean-up."
)
SHARED_RUN = (
    "Both brokers ran at the same time and shared resources. Do not use these numbers to rank them."
)


def scenario(experiment: dict[str, Any]) -> list[tuple[str, str]]:
    """What this run asked of each broker."""
    request, machine = experiment["request"], experiment["manifest"] or {}
    cfg = request["config"]
    pace = f"{cfg['rate']:,g} per second" if cfg["rate"] else "as fast as possible"
    rows = [
        ("Orders in each run", f"{cfg['events']:,}, sent {pace}"),
        ("Work in each run", f"{cfg['events'] * 4:,} service tasks (each order goes to four)"),
        ("Order size", f"{cfg['payload_bytes']:,} bytes"),
        ("Workers", f"{cfg['workers_per_service']} for each service"),
        ("Runs", f"{request['repetitions']} for each broker"),
        ("Limits for each broker", "4 CPU cores and 4 GiB of RAM"),
        ("Server", machine.get("cpu_model", "not recorded")),
    ]
    preset = PRESET_BY_KEY.get(experiment["preset"])
    special = cfg["faults"] or cfg["failure_rate"] or cfg["spike"] or cfg["replay_check"]
    if preset and special:
        rows.insert(0, ("What happens", preset.purpose))
    return rows


def headline(rows: dict[str, dict[str, Any]], faults: bool) -> str:
    """The same sentence as the Compare page."""
    names = {"kafka": "Kafka", "rabbitmq": "RabbitMQ"}
    done = {
        b: min((v for v in rows["full_order_pct"][b]["runs"] if v is not None), default=None)
        for b in names
    }
    p99 = {b: readable(rows["order_p99"][b]["median"], "ms") for b in names}
    ran = [b for b in names if done[b] is not None]
    if not ran:
        return "No run finished."
    if len(ran) == 1:
        only = ran[0]
        return (
            f"{names[only]} completed {readable(done[only], '%')} of orders, "
            f"99 in 100 within {p99[only]}."
        )
    if all(value == 100 for value in done.values()):
        complete = "Both completed every order"
    else:
        complete = " and ".join(
            f"{names[b]} completed {readable(done[b], '%')} of orders" for b in ran
        )
    if faults:
        return f"{complete}, despite a failure caused on purpose."
    return (
        f"{complete}. 99 in 100 finished within {p99['kafka']} on Kafka "
        f"and {p99['rabbitmq']} on RabbitMQ."
    )
