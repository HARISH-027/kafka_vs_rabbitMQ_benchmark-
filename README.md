# BrokerBench: Apache Kafka and RabbitMQ on the same job

A proof of concept that runs the **same orders** through Apache Kafka and RabbitMQ, with the **same limits**, and compares processing time, CPU, RAM and disk. A web dashboard starts the tests, shows orders moving live, replays past runs and produces PDF and Excel reports.

## The use case

An online shop receives orders. Every order must reach four separate services:

| Service | Its job |
|---|---|
| **Payment** | Charges the customer |
| **Inventory** | Reserves the stock |
| **Notification** | Tells the customer |
| **Analytics** | Records the sale |

An order is **complete only when all four have finished**, so 1,000 orders make 4,000 service tasks.

A message broker sits between the shop and the services. It accepts each order, keeps it safe and hands it to all four, so a slow or stopped service does not hold up the shop. This project asks: **how do Kafka and RabbitMQ compare at that job?**

The orders and the four services are simulated. The brokers and all measurements are real.

## How each broker does it

**Kafka** writes each order once to a shared log. All four services read that copy, and each remembers how far it has read. Orders stay until a time limit ends, so they can be read again.

```mermaid
flowchart LR
  S[Order sender] --> T["Kafka topic: one shared log, 8 partitions"]
  T --> P[Payment]
  T --> I[Inventory]
  T --> N[Notification]
  T --> A[Analytics]
```

**RabbitMQ** has one queue for each service. The exchange puts every order in all four. An order leaves a queue once that service has finished it.

```mermaid
flowchart LR
  S[Order sender] --> X[RabbitMQ exchange]
  X --> Q1[Payment queue] --> P[Payment]
  X --> Q2[Inventory queue] --> I[Inventory]
  X --> Q3[Notification queue] --> N[Notification]
  X --> Q4[Analytics queue] --> A[Analytics]
```

## Results at 5,000 orders per second

Three matched pairs of three-minute runs on one server, with 1 KiB orders. Each broker completed 2,700,000 orders. **None were lost or processed twice.** Values are the median of three runs.

| | Kafka | RabbitMQ |
|---|---|---|
| Time to complete an order, typical (P50) | 5.34 ms | **1.63 ms** |
| Time to complete an order, slow 1 in 100 (P99) | **12.3 ms** | 20.1 ms |
| CPU used, average (of 4 cores) | **0.75 cores** | 3.39 cores |
| RAM used, peak (of 4 GiB) | 2.55 GiB | **247 MiB** |
| Disk growth | 1.25 GiB | **5.6 MiB** |

At this load, Kafka needed much less CPU and kept the order history. RabbitMQ needed much less RAM and disk, and handled a typical order faster.

Read these with care:

- **The P99 result is not settled.** Our own test programs were near their CPU limit, which may have slowed RabbitMQ's slowest orders.
- **Kafka's disk use is by design.** It still held every order, including the warm-up. RabbitMQ had removed the finished ones.
- **The two confirm differently.** RabbitMQ saves an order to disk before confirming it. Kafka confirms first and normally relies on copies on other servers, which a single-server test does not have.
- **This is not the most either broker can do**, and it does not show which one suits production. See [limitations](docs/LIMITATIONS.md).

## What you can test

| Test | Question it answers |
|---|---|
| Quick demo | How do they compare on 1,000 orders? |
| Pause and catch up | What happens when one service stops for a while? |
| Worker crash | Is anything lost or done twice when a service dies mid-order? |
| Broker restart | Do stored orders survive? |
| Failures and retries | What happens to orders that keep failing? |
| Late subscriber | Can a new service read old orders? |
| Where the data lives | How much RAM and disk do waiting orders need? |
| Traffic spike | What happens at ten times the normal rate? |

You can change the number of orders, orders per second, order size and workers per service.

## How the comparison is kept fair

- Both brokers get identical orders, on an identical schedule, with the same CPU and RAM limits.
- They run one at a time with fresh data, and the one that goes first alternates.
- A warm-up runs before measuring, so start-up speed does not count.
- Every order is checked one by one against written records, not the broker's own counters.
- A difference is only called "better" when it holds in every pair, with at least three pairs.

## Start

On the server (Linux, Docker with Compose, `uv` and Python 3.12 for tests; no sudo):

```bash
scripts/preflight.sh      # read-only check of the server
scripts/lab.sh up         # create .env with new secrets, build, start, and print the sign-in link
uv sync                   # only for the tests and command-line scripts
```

Forward port 18081 to your own computer (VS Code: Ports, Forward a Port, 18081), then open the printed link. Without VS Code, see [REMOTE_SETUP.md](REMOTE_SETUP.md).

| Command | Does |
|---|---|
| `scripts/lab.sh url` | Prints the sign-in link again |
| `scripts/lab.sh status` | Shows what is running |
| `scripts/lab.sh smoke [preset]` | Runs a preset on both brokers and checks every order |
| `scripts/lab.sh down` | Stops the lab; keeps results |
| `scripts/lab.sh cleanup` | Deletes containers and broker data after confirmation; keeps results |

## Run a comparison

Open **Run**, pick a test, then press **Run Kafka**. When it finishes, press **Run RabbitMQ to compare**: it gets the same orders and settings. Or run both, one after the other.

| Page | Shows |
|---|---|
| **Compare** | Processing time, CPU cores and storage, side by side |
| **Live flow** | Orders moving through each broker |
| **Storage** | RAM and disk at any moment of a run |
| **Run** | The tests and their settings |
| **Fault lab** | Buttons that cause a failure while a test is running |
| **History** | Past runs: replay, compare, or download as PDF, Excel, CSV or JSON |

"Side by side" runs both brokers at once to explain the flow. It is never ranked, because they share the server.

### The official benchmark is locked

Formal presets need an agreed time on the shared server. When that is agreed, set `BB_ALLOW_HEAVY=1` in `.env` and run `scripts/lab.sh up`.

| Preset | Rate | Measured orders per broker |
|---|---|---|
| Low | 100/s | 90,000 |
| Medium | 1,000/s | 900,000 |
| High | 10,000/s | 9,000,000 |

Each is five matched pairs of three-minute runs, about 64 minutes. To choose the number of pairs and the rate, as for the results above (about 40 minutes):

```bash
.venv/bin/python scripts/benchmark.py 3 high:5000
```

## Resource limits

The safety limits below were chosen for a shared server with 48 threads and 251 GiB of RAM. **On a smaller machine, lower them in `.env`**, and change the CPU numbers there to ones your machine has.

| Part | CPU | RAM |
|---|---|---|
| Broker being tested | 4 | 4 GiB, no swap |
| Workers | 6 (4 side by side) | 3 GiB |
| Order generator | 2 | 1 GiB |
| Runner, dashboard, telemetry | 2 | 3 GiB |

A run will not start with less than 120 GiB of free server RAM. It stops itself if free RAM falls below 100 GiB, server CPU stays above 70%, disk pressure passes 20%, free disk drops below 200 GiB, broker data passes 15 GiB or the lab passes 40 GiB. The values are in `.env`.

## Tests

```bash
uv sync
.venv/bin/pytest                      # unit tests, seconds
.venv/bin/pytest -m integration       # both real brokers; BB_FRESH=1 runs everything again
.venv/bin/pytest -m browser           # uses an installed Chromium, or: .venv/bin/playwright install chromium
docker compose exec -T generator python - < scripts/generator_capacity.py   # can the generator keep up?
.venv/bin/ruff check src tests scripts && .venv/bin/mypy
cd frontend && npm ci && npm test && npm run build
```

## Code

| Folder | Holds |
|---|---|
| `src/brokerbench/core` | Models, order generation, evidence files, statistics, presets. No broker code |
| `src/brokerbench/workload`, `workers` | Order generator and the four services |
| `src/brokerbench/runner`, `collectors` | Runs a trial, takes readings, checks safety limits, writes the result |
| `src/brokerbench/api` | Dashboard API, live stream, reports |
| `src/brokerbench/helper` | Small host program that may start and stop only this lab's two brokers |
| `frontend/src/features` | One folder per page |

More: [architecture](docs/ARCHITECTURE.md), [every metric](docs/METRICS.md), [five-minute demo](docs/DEMO.md), [limitations](docs/LIMITATIONS.md).
