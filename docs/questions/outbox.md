## Level 1: Foundations

**1. In one sentence, what problem does the outbox solve?**
Postgres and Kafka are two separate commits, so if either one fails we have problems—if Kafka fails, the DB has updated values but other services never hear about it; if the DB fails, Kafka already pushed an event for something that never happened—and the outbox solves this by committing the DB change and the event row together in Postgres so a separate relay can publish to Kafka.

**2. Which two things are written in the same transaction?**
Both writes live strictly inside Postgres on `qtx` (`WithTx`): the service's business/domain change and the `InsertOutboxEvent` row into the `outbox` table. Kafka isn't touched here—either both SQL writes commit together, or neither does.

**3. What does the relay do, and exactly when does it mark a row published?**
The relay reads unpublished rows (`published = false`), publishes them to Kafka, and marks them published only when `PublishRaw` returns `nil`—meaning the broker confirmed the write.

**4. What delivery guarantee does it give, and what's the price?**
It guarantees at-least-once delivery, at the price of possible duplicates—so downstream consumers must be idempotent. You also pay polling latency and a linearly growing outbox table that needs periodic cleanup.

---

## Level 2: Your Code

**5. In `payment-service/consumer.go`, which calls sit between `Begin` and `Commit`?**
Right after `Begin`, we call `defer tx.Rollback()`. Inside the transaction on `qtx`, we run `CreatePayment`, `UpdatePaymentStatus`, and `InsertOutboxEvent` (inserting into the outbox table), then call `tx.Commit()`. If any step fails, the rollback undoes all of it.

**6. In `processBatch`, what happens when `PublishRaw` fails? Why `break` and not `continue`?**
When `PublishRaw` fails, we `break` out of the loop—the rows before it that were already marked published still commit normally, while the failed row and everything after it stay `published = false` and get retried on the next 5-second tick. We `break` instead of `continue` to halt the rest of the batch and preserve order—so something like `OrderCancelled` can't overtake `OrderCreated`.

**7. Name the three outbox gauges and say what each one tells you.**
We have three outbox metrics: **unpublished count** for backlog size, **oldest unpublished age** to distinguish a healthy traffic spike from a stalled relay, and **publish failures** to tell me whether Kafka writes are actively failing.

**8. Why a 5-second ticker, and what does it cost?**
A 5-second timer keeps the code simple and DB polling load low, at the cost of up to 5 seconds of added latency per service hop. If we needed sub-second latency, we'd switch to `LISTEN/NOTIFY` or Debezium.

---

## Level 3: What Happens If…

**9. The process is `kill -9`'d after `WriteMessages` returns `nil` but before `Commit`.**
On `kill -9`, the OS kills the Go process immediately (so `defer` never runs), but Postgres detects the dropped connection and rolls back the uncommitted `MarkOutboxEventPublished` update. So while the event is already in Kafka, the row stays `published = false` in Postgres. When the service comes back up, it gets republished—creating a duplicate that our consumer idempotency handles safely.

**10. Kafka is down for 10 minutes, then returns.**
While Kafka is down, the write side stays open—new transactions keep committing to Postgres with outbox rows sitting at `published = false`. Every 5 seconds the relay retries, fails `PublishRaw`, and halts the batch to preserve order while outbox age climbs and `OutboxStuck` fires. Once Kafka is back up, the backlog drains in 50-row batches and events process normally.

**11. `MarkOutboxEventPublished` fails after a successful publish.**
This comes right after `PublishRaw`, so the event is already published in Kafka, but when `MarkOutboxEventPublished` fails, Postgres rolls back the transaction. The row stays `published = false`, gets retried on the next tick, and we safely deduplicate it with consumer idempotency.

**12. Two replicas tick at the same moment.**
We have `FOR UPDATE SKIP LOCKED` with `LIMIT 50` for this exact reason—if the first 50 rows are already locked by one replica, the other replica skips them without blocking and moves straight to the next 50.

**13. The writer has no `RequiredAcks`. What breaks, which suite check catches it, and why isn't it obvious from reading the code?**
Omitting `RequiredAcks` leaves it at Go's zero value of `0` (`kafka.RequireNone`), so `WriteMessages` returns a `nil` error without waiting for broker confirmation even when Kafka is down. `processBatch` then marks rows `published = true` while zero messages reach Kafka and orders stay stuck `PENDING` forever. This is caught by `e2e_verify.sh` section 9 and the outbox invariant guard, and it isn't obvious from reading the code because an omitted struct field compiles cleanly and passes every happy-path test while Kafka is up.

---

## Level 4: Design Depth

**14. Why is exactly-once impossible across Postgres and Kafka, and what do you do instead?**
Exactly-once across Postgres and Kafka is impossible because they don't share a transaction, and with network delays or crashes mid-flight, something can drop after one side succeeds—leaving an update on one side and nothing on the other. Instead, we guarantee at-least-once delivery and compensate by deduplicating with idempotency checks on the consumer, giving effectively-once processing.

**15. How can an event be published out of order even with `ORDER BY created_at`?**
Even with a single relay, `ORDER BY created_at` can publish out of order because Postgres's `now()` records transaction start time, not commit time. If Tx A starts first but Tx B commits first and the relay polls in between, it only sees B and publishes B before A. Also, rows inserted in the same transaction share an identical `created_at`, so you need `id` as a tiebreaker (`ORDER BY created_at ASC, id ASC`).

**16. How does `SKIP LOCKED` affect ordering across replicas, and when would that matter?**
With `SKIP LOCKED`, one replica locks the first 50 rows and another moves straight to the next 50. If the first replica fails or just runs slower, the second one still publishes and commits its batch first. That matters whenever two dependent events for the same `aggregate_key` (same order) sit in the outbox at the same time—like `OrderCreated` and `OrderCancelled`—because the later one can land on Kafka first.

**17. The outbox table grows forever. How do you clean it up safely?**
Filtering the query won't clear up the table, and reads will slow down as history grows (unless you add a partial index `WHERE published = false`). To actually clean it up safely, only remove rows that are past our retention window **and** have `published = true`—ideally by range-partitioning on `created_at` and dropping old partitions (or running small batched deletes) so you don't trigger heavy `VACUUM` bloat.

**18. Polling vs `LISTEN/NOTIFY` vs Debezium: pick one for 10,000 events per second and justify it.**
At 10,000 events/sec, **Debezium** is the right pick. Polling hammers Postgres with write amplification across two transactions (`INSERT`, then `SELECT FOR UPDATE` + `UPDATE published = true` + `VACUUM` churn). `LISTEN/NOTIFY` has an 8KB per-message payload limit, serializes on a global commit queue lock, and drops notifications if a listener disconnects—so you still need a fallback poller. Debezium works directly off Postgres's WAL with zero polling/update load and automatically publishes in exact commit order (solving the out-of-order problem too), at the cost of running Kafka Connect and monitoring Postgres replication slots so WAL doesn't fill the disk.

---

## Level 5: Hero (Interview Mode)

**19. Design this for 50 replicas with strict per-order ordering.**
Running 50 `SKIP LOCKED` pollers breaks per-order ordering because two replicas can grab two events for the same `order_id` concurrently and race to Kafka. The fix: keep the 50 app replicas writing to Postgres, remove the 50 pollers, and move to **Debezium** reading Postgres's WAL in exact commit order while keying Kafka messages by `order_id` so every order stays on one partition. That also eliminates polling latency, with the drawback of Kafka Connect ops and monitoring replication slots. *(If Debezium isn't an option, shard the outbox by `hash(order_id) % M` with leases or advisory locks so only one relay owns each shard at a time.)*

**20. Your lead asks: "why not just use Kafka transactions?"**
Kafka transactions don't solve this because they're purely internal to Kafka (for atomic consume-and-produce pipelines across topics). Kafka doesn't share a transaction with Postgres, so we still have two separate commits—it doesn't help with the dual-write problem at all.

**21. A teammate says: "publish to Kafka inside the DB transaction to cut latency." Respond.**
Putting a network call inside an open DB transaction holds row locks and pins a `pgxpool` connection hostage during Kafka latency or timeouts—which can exhaust the pool. Worse: if Kafka fails, do we abort the DB commit too? And if Kafka succeeds but the DB commit fails, we've emitted a phantom event we can't roll back. If latency is the real concern, keep Kafka out of the transaction and look at `LISTEN/NOTIFY` or Debezium instead.

**22. Tell the order 9 bug as a 2-minute story: symptom, evidence, root cause, fix, and how you'd prevent a regression.**
While running a chaos test where I stopped Kafka mid-flight, Order 9 got stuck in `PENDING` forever—Postgres had the outbox row marked `published = true`, yet nothing showed up on Kafka or in the other services' databases. The root cause was omitting `RequiredAcks` in `NewPublisher`: `segmentio/kafka-go` defaults it to `0` (`kafka.RequireNone`), so `WriteMessages` returned a `nil` error without waiting for broker confirmation, letting `processBatch` mark a lost event as `published = true`. The fix was setting `RequiredAcks: kafka.RequireAll` with synchronous writes so it waits for broker confirmation before marking the row published, and keeping an invariant guard in `e2e_verify.sh` section 9 verifying every published outbox row actually exists on Kafka.