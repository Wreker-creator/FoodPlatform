## Topic 2: Kafka Producer Acks

### Level 1: Foundations

**2.1 What is the difference between `RequireNone`, `RequireOne`, and `RequireAll`?**
`RequireNone` doesn't wait for acknowledgment from anyone. `RequireOne` waits for the partition leader, and `RequireAll` waits for the partition leader and every in-sync replica (ISR) as well.

**2.2 What does a `nil` error from `WriteMessages` mean for each ack level?**
In the case of `RequireNone`, `nil` just means the message hit our local socket and no acknowledgment of receipt is needed. In the case of `RequireOne`, `nil` means the partition leader wrote it, but the replicas may not have copied it yet. `RequireAll` proves the leader and every ISR have it, which is what actually allows us to mark the outbox row published.

**2.3 What does a partition key do, and what ordering does it give you?**
Our producer sets a partition key like `order_id`, which Kafka hashes to route every event for that order to the exact same partition. Since Kafka only guarantees FIFO within a single partition, keying by `order_id` gives strict per-order ordering while still letting different orders scale in parallel across partitions.

---

### Level 2: Your Code

**2.4 Explain every setting in your publisher's `kafka.Writer` block.**
`Addr` is the broker TCP address we connect to, `Topic` is what the writer publishes to, and `AllowAutoTopicCreation` is kept `true` locally even though we pre-create topics in Docker Compose (in prod we'd flip it to `false` so a typo fails loudly). `Balancer` is kept for per-order partitioning, `RequiredAcks` is set to `RequireAll` on every service's publisher so we wait for Kafka's leader + ISRs, `Async: false` keeps writes synchronous, and `BatchTimeout: 10ms` stops writes from stalling on `kafka-go`'s 1-second default.

**2.5 Besides the publishers, which other writers did you change, and why?**
Besides the publishers, I updated `dlqWriter` in the consumers to use `kafka.RequireAll` and `Async: false` for the same reasons. I changed it to `RequireAll` because `RequireNone` could silently drop a poison pill—once `routeToDlq` returns `nil`, the consumer calls `CommitMessages` on the source topic, so the failed message would vanish from both topics.

**2.6 Why `Async: false` and a `BatchTimeout` of `10ms`?**
Both are set inside `NewPublisher`. `Async: false` means `WriteMessages` is synchronous so `processBatch` actually blocks for the broker ack instead of buffering in memory and returning `nil` immediately. `BatchTimeout: 10ms` overrides `kafka-go`'s default of `1s`—because `processBatch` publishes one row at a time synchronously, a 1-second timeout stalls every row for a full second (50 rows = 50 seconds holding Postgres locks), while `10ms` brings that down to around half a second.

---

### Level 3: What Happens If…

**2.7 Kafka is down when `processBatch` runs. What does `WriteMessages` do, and what is held in Postgres meanwhile?**
`WriteMessages` blocks until its retries or write timeout expire, then returns an error signifying the broker is down. That triggers our halt so the batch stops—no further publishes are attempted and rows aren't marked published. Meanwhile, for as long as `WriteMessages` is hanging, Postgres is holding an open transaction, a `pgxpool` connection, and `FOR UPDATE SKIP LOCKED` row locks on those 50 outbox rows—which is why a bounded write timeout matters.

**2.8 The broker stores the message, but the ack is lost on the way back. What does the relay do next, and what's the result?**
The relay can't tell a lost ack from a failed write—`WriteMessages` just times out and returns an error. Because of the error, `processBatch` doesn't mark the row published and breaks out of the batch. On the next 5-second tick, it republishes that exact same row, creating a duplicate on Kafka that our consumer deduplicates via `processed_events`.

**2.9 Kafka is down for 10 minutes. What do the three outbox gauges show over that time?**
Over those 10 minutes:
- `unpublished_count` climbs steadily as new orders keep writing `published = false` rows to Postgres while nothing drains.
- `oldest_unpublished_age` climbs linearly up to 10 minutes and trips the `OutboxStuck` alert.
- `publish_failures` ticks up every 5 seconds on each failed relay attempt.

