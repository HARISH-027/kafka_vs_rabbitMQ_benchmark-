# Limitations

## What the results cannot tell you

- **One server.** Nothing here measures failover, replication or a multi-node cluster.
- **A shared server.** Other people's work runs alongside. Runs disturbed by it are flagged, not hidden.
- **Different promises.** RabbitMQ confirms after persisting to disk. Kafka confirms once the order is in its log, lets Linux write it to disk later, and relies on replicas for safety. This test has no replicas, so Kafka's confirmation is the weaker one. The broker restart test is a clean process restart, not a power cut.
- **Kafka's 5 ms wait.** Kafka's client groups orders for up to 5 ms by default. At low rates that is a large part of its waiting time. It is Kafka's standard setting, so it was left on (`linger_ms` in the run settings sent to the API).
- **Our own programs have limits.** The Kafka client library is written in C and the RabbitMQ one in Python, so RabbitMQ's workers need more CPU for the same orders. In 20-second trials with two workers per service, they used nearly all of their 6 cores at both 5,000 and 10,000 orders per second. At 10,000 this caused a backlog and long waits, so those times do not describe RabbitMQ itself. Runs like this are flagged. Kafka's generator also polls while it waits, so its CPU looks high at any rate.
- **Synthetic work.** The services wait a set time instead of doing real work.
- **Short demo runs** show behaviour. Do not quote their speed numbers.

## Known measurement details

- Kafka preallocates index files. "Disk used" counts blocks really allocated; "File sizes" also counts the preallocated space.
- Broker counters (queue lengths, group positions) can trail the exact counts by a few seconds, so "kept" may still show orders at the moment all work is finished.
- RabbitMQ stores messages under 4 KiB separately in each queue, so a 1 KiB order waiting in four queues takes four times the space. Kafka stores it once. Larger orders are shared between RabbitMQ's queues, so test your real message size.
- Disk writes come from the container's block counters. Linux writes cached data later, so writes can appear after the orders that caused them.
- RAM includes file cache, which Linux can take back. The Storage page shows the parts separately.
- Readings are taken about twice a second, so a shorter peak can be missed.
- The telemetry readers use a small amount of each broker's CPU, for both brokers alike.

## Not built

- Three-node clusters and failover (needs approval for more resources)
- Simulated demo mode: everything shown is measured
- A rate by payload-size heatmap, cost estimates, Kafka Streams and Share Groups
