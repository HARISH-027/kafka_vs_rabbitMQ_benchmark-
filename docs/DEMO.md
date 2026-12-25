# Five-minute demo

Beforehand: run "Pause and catch up", "Late subscriber" and "Where the data lives" on both brokers. Press full screen.

| Time | Do | Say |
|---|---|---|
| 0:00 | **Run**, Quick demo, **Run Kafka** | "One thousand orders, each needing four services. Both brokers get exactly the same orders and the same limits: 4 CPU and 4 GiB." |
| 0:20 | **Live flow** while it runs | "These dots are real orders. Kafka writes each order once, and every service reads the same log." |
| 1:10 | **Run**, **Run RabbitMQ to compare**, back to **Live flow** | "RabbitMQ gives each service its own queue. A finished order leaves the queue." |
| 2:10 | **History**, Pause and catch up, **Replay** | "We stopped analytics. The others carried on. Watch the backlog build, then drain." |
| 3:00 | **History**, Late subscriber, **Storage** | "A new service joins afterwards. Kafka still has the old orders. RabbitMQ has already removed them." |
| 3:20 | **History**, Where the data lives, **Storage**, "Largest backlog" | "With every service paused, RabbitMQ holds a copy per service. Kafka holds one copy for all." |
| 3:50 | **Compare**; click a row | "Each number opens to show how it was calculated." |
| 4:30 | Stay on **Compare** | "This is a short demo on a shared server. The official benchmark repeats every test five times before we call a difference real." |

Expect: which is better? Neither, in general. Kafka keeps history that new services can re-read, and pays for it in disk. RabbitMQ removes work as it is done. Quote numbers only from the official benchmark.
