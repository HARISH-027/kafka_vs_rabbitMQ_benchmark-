# Architecture

```mermaid
flowchart LR
  Browser -->|"port 18081, SSH tunnel"| API
  subgraph Server
    API -->|commands| Runner
    Runner -->|"start, stop, readings"| Helper["Host helper (Unix socket)"]
    Helper -->|"only these two"| Brokers
    Runner --> Generator
    Runner --> Workers
    Generator -->|orders| Brokers["Kafka or RabbitMQ"]
    Brokers --> Workers["Workers: payment, inventory, notification, analytics"]
    Generator --> Evidence[("Evidence files")]
    Workers --> Evidence
    Runner --> Evidence
    Evidence --> API
    Prometheus --> Brokers
    Runner --> Prometheus
  end
```

## How the two brokers are used

| | Kafka | RabbitMQ |
|---|---|---|
| Layout | One topic, 8 partitions, four consumer groups | One fanout exchange, four durable queues |
| Accepted when | `acks=all`, idempotent producer: in the log | Publisher confirm: persisted to disk |
| Finished when | Offset committed after the work, in batches | Each message acknowledged after the work |
| Finished orders | Stay until retention expires | Removed |

## Decisions

- **Evidence before acknowledgement.** A worker writes its completion record before telling the broker. A crash in between causes a repeat, never a silent loss, and repeats are recognised by order and service.
- **Counts come from the records**, matched order by order, not from broker counters. Broker counters are shown separately.
- **One clock.** All containers use the server's monotonic clock, so times taken in different programs can be subtracted.
- **The runner is separate from the dashboard.** Closing the browser or stopping the API does not affect a run.
- **The live view and the replay are the same file**, `telemetry.jsonl`, so a replay cannot differ from what was shown.
- **No Docker socket in any container.** The host helper accepts a fixed list of actions for this project's Kafka and RabbitMQ only.
- **Kafka's native client runs in its own process.** It crashed once during testing (cause not found; about 1,300 attempts did not repeat it). A lost process is now replaced and the run continues, and a crash prints where it happened.
- **Fresh broker data for each run**, and the order of brokers alternates between pairs.
