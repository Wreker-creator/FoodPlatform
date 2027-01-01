## Topic 3: Idempotency

### Level 1: Foundations

**3.1 What is idempotency, in one sentence?**
Idempotency means processing the same request or event multiple times leaves the system in the exact same state as processing it once, with no duplicate side effects.

**3.2 Event-level vs business-level idempotency: what's the difference?**
Event-level idempotency deduplicates by `event_id` in `processed_events`, catching redeliveries of the exact same Kafka message. Business-level idempotency enforces the rule on the domain data itself—like `UNIQUE(order_id)` on `payments`—so even a brand-new `event_id` for the same order can't charge the user twice.

**3.3 Name three reasons duplicates happen in your system.**
1. **Outbox relay crash or lost ack:** Kafka stores the message, but the ack drops or the relay crashes before marking `published = true`, so the next 5-second tick republishes it.
2. **Consumer crash before offset commit:** The consumer commits its DB change but dies before `CommitMessages` succeeds, so Kafka redelivers the message on restart.
3. **Consumer rebalance:** A rebalance reassigns the partition mid-processing from the last committed offset, so another consumer processes the same message again.

---

### Level 2: Your Code

**3.4 Walk through `InsertProcessedEvent`, `ON CONFLICT DO NOTHING`, and `rowsAffected`.**
`InsertProcessedEvent` tries to insert the `event_id` into `processed_events` with `ON CONFLICT DO NOTHING` inside the same DB transaction as our business logic. `rowsAffected` tells us whether Postgres actually inserted a new row (`1`) or skipped it because it already existed (`0`). If it's `1`, we run the business update; if it's `0`, we bail out early and do nothing. Using `ON CONFLICT` instead of a `SELECT` keeps the check atomic if two consumers race.

**3.5 How are event IDs built, and why must they stay stable across republishes?**
Event IDs are built as `<service>-<outbox_row_id>`, like `inventory-12` using `e.ID` from the outbox table. The service prefix stops IDs from colliding across different services' outbox tables, and tying it to `e.ID` keeps it identical across retries—if we generated a new ID every time we published, a republish after a crash would bypass `processed_events` and get processed twice.

**3.6 What does a duplicate return, and why not retry or error?**
When `rowsAffected == 0`, we catch our internal `ErrDuplicateEvent` and return `nil` to the consumer loop. We don't retry because we've already processed it once (a duplicate will always stay a duplicate), and we don't return an error because it's not a system fault—returning an error would either pollute the DLQ or stop `CommitMessages` from advancing the Kafka offset.

---

### Level 3: What Happens If…

**3.7 The `processed_events` insert and the business change are in different transactions. What goes wrong in each order?**
Currently they sit inside the same transaction. If we split them and crash in between, both orders break:
- **`processed_events` commits first → crash:** On retry, the consumer sees the `event_id` and skips—so the business update (like the payment) is lost forever.
- **Business change commits first → crash:** On retry, the `event_id` isn't logged yet—so the business logic runs again and causes a double charge.

**3.8 A stale `InventoryReserved` arrives with a brand-new `event_id` for an already-paid order. What happens now, and what happened before the fix?**
Because it's a brand-new `event_id`, `processed_events` lets it right through (`rowsAffected == 1`). Before the fix, that caused a double charge, but with `UNIQUE(order_id)` in the `payments` table, Postgres catches it and blocks the second charge.

**3.9 Two events for the same order are processed at the same instant. What stops the double charge?**
Even if both hit Postgres at the exact same instant before either commits, Postgres locks the unique index on `payments(order_id)` (and on `processed_events(event_id)` if they share the same ID). The second transaction blocks until the first commits, then immediately hits the unique conflict and can't charge twice.

---

### Level 4: Design Depth

**3.10 `processed_events` grows forever. How do you clean it up safely?**
We clean it up with age as the factor, dropping rows older than Kafka's retention span plus any DLQ redrive window (like 14–30 days). To avoid `VACUUM` bloat, we range-partition the table by date and `DROP` old partitions, while keeping business-level constraints like `UNIQUE(order_id)` as the permanent safety net.

**3.11 How would you make `POST /orders` idempotent for a client that retries on timeout?**
Have the client generate a unique `Idempotency-Key` header per checkout click and send the same key on retries. The server stores that key in a table with a `UNIQUE` constraint inside the same transaction as `CreateOrder`, so retries with the same key don't create duplicates and instead return the original order response. If the user intentionally wants to place a second order, the UI generates a new key so both go through.

**3.12 Where else in the platform could a business-level duplicate hide?**
Three places where we need business-level idempotency:
- **Inventory reserve:** Without a `UNIQUE(order_id, product_id)` constraint, inventory gets double-deducted for the same order.
- **Stock release:** Running `stock = stock + qty` twice creates phantom inventory out of thin air, which is why we use guarded state updates (`WHERE status = 'RESERVED'` → `RELEASED`).
- **Notifications:** Without a unique constraint on `(order_id, notification_type)`, the user might receive the same notification multiple times.

---

### Level 5: Hero

**3.13 Tell the double-charge bug as a 2-minute story: symptom, evidence, root cause, fix, regression check.**
While testing duplicate delivery, an order ended up double-charged. Checking Postgres showed two payment rows for the same `order_id`, and `processed_events` had two different `event_id`s both logged as processed for that order. The root cause was that we only had event-level idempotency (`processed_events`), so a second `InventoryReserved` event with a brand-new `event_id` walked right through and got processed normally. To fix it, I added a `UNIQUE(order_id)` constraint on the `payments` table so Postgres blocks a second charge for the same order. To prevent regressions, I added a test that injects a second `InventoryReserved` with a new `event_id` for an already-paid order and asserts the payment count stays `1`.

**3.14 Design idempotency for an external payment-provider call that may time out.**
First, in a short DB transaction, we insert a `PENDING` payment row with `UNIQUE(order_id)` and save a stable `idempotency_key`, then commit so we're not holding a `pgxpool` connection open during a slow HTTP call. Next, outside any transaction, we call the external payment provider passing that `Idempotency-Key` header—if the request times out and we retry, we reuse the exact same key from Postgres so the provider deduplicates it and returns the original charge result instead of charging twice. Once we get a final result, a second short transaction updates the payment status and writes the outbox event atomically.