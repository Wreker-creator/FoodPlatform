# End-to-End Verification & Chaos Suite (`e2e_verify.sh`)

## What It Is

`e2e_verify.sh` is a self-contained Bash verification and chaos runner (131 assertions in the standard run) requiring only `bash`, `curl`, `awk`, `grep`, and `sed` (no `jq` or Python). It rebuilds the full Docker Compose stack from a clean slate, sends real HTTP and Kafka traffic, injects failures and concurrency races, and validates Postgres state, Kafka topics, Prometheus metrics, and alert rules after every step.

It uses `set -uo pipefail` (deliberately without `-e`) so every section runs to completion and reports a full `PASS` / `FAIL` summary at the end, exiting with a non-zero status code if any check fails (CI-ready). A `trap cleanup EXIT` hook ensures `kafka` and `payment-service` are restarted even if you abort mid-chaos.

---

## How to Run It

- **macOS / Linux:** run directly in Terminal.
- **Windows:** run in **WSL2** or **Git Bash** (not `cmd.exe` or PowerShell) with Docker Desktop running. If Windows line endings cause `\r: command not found`, run `dos2unix e2e_verify.sh` first.

```bash
cd /path/to/FoodPlatform          # directory containing docker-compose.yml
chmod +x e2e_verify.sh
./e2e_verify.sh                   # standard 131-check run
```

**Optional slow alert check (~3 extra minutes):**
```bash
RUN_OUTBOX_ALERT=1 ./e2e_verify.sh
```
This additionally stops Kafka long enough to trigger the `OutboxStuck` Prometheus alert (`>30s` age + `10s` `for` duration) and confirms full drain after recovery.

**Before running:**
- Section 1 executes `docker compose down -v`, wiping all Postgres volumes so order IDs start sequentially at `1`.
- Open Grafana at `http://localhost:3000` (`Platform Health & Kafka Pipeline`) during the run to watch the outbox, lag, and funnel panels react live.

---

## Key Mechanics Built Into the Script

- **Polling over fixed sleeps:** `wait_for` polls every 2s up to a timeout, and `settle_stock` waits for 3 consecutive identical stock reads before boundary assertions.
- **Dynamic replica port discovery:** `refresh_order_urls` inspects Docker port mappings for every running `order-service` replica and round-robins concurrent orders across all discovered host ports.
- **Outbox delivery invariant (`expect_published_on_topic`):** Compares every `outbox` row marked `published = true` (`<prefix>-<id>`) against the actual `event_id`s present on its Kafka topic (`order-events`, `inventory-events`, `payment-events`). Any row marked sent that never reached Kafka fails the run.

---

## What Happens, Section by Section

| Section | Focus | What Is Verified |
| :--- | :--- | :--- |
| **1–2** | **Clean Rebuild, Health & Seeding** | Wipes volumes, builds with `--no-cache`, waits for all 4 Prometheus targets (`up == 1`), verifies consumers/publishers started, checks Grafana provisioned dashboard exists, and seeds `product_id = 1` with `100` units. |
| **3** | **Path 1: Happy Path** | Order 1 (`22 x 9.99 = 219.78 < 1000`): reaches `CONFIRMED`, stock drops to `78`, 1 payment row, 1 notification row, all 3 outboxes drained (`published = true`), and `processed_events` populated across all 4 DBs. |
| **4** | **Path 2: Insufficient Inventory** | Order 2 (`500` units `> 78`): `InventoryRejected` cancels order, stock remains `78`, cancellation notification recorded. |
| **5** | **Path 3: Payment Failure & Saga Compensation** | Order 3 (`10 x 150.00 = 1500 > 1000`): inventory reserves (`78 -> 68`), payment fails (`FAILED`), order transitions to `CANCELLED`, `OrderCancelled` triggers compensating stock restoration (`68 -> 78`), cancellation notification recorded. |
| **6** | **Path 4: Idempotency & Stale-Event Guard** | Replays duplicate `OrderCreated` (`order-1`) -> inventory skips, stock stays `78`. Injects stale `InventoryReserved` with a new `event_id` (`inventory-999`) for already-`CONFIRMED` Order 1 -> `order-service` rejects stale state transition **and** `payment-service` business idempotency (`UNIQUE (order_id)`) ensures Order 1 still has exactly `1` payment row. Verifies `kafka_events_processed_total{status="duplicate"} >= 1`. |
| **7** | **Path 5: Poison Pill & DLQ** | Sends malformed raw bytes (immediate DLQ) and corrupt inner payload (3 retries + backoff -> DLQ) to `inventory-events`. Verifies **both** `order-service` and `payment-service` route both poison pills, `dead-letter-events` holds `>= 4` quarantined messages (`2 x 2`), retry warnings are logged, and `kafka_dlq_messages_total >= 2`. |
| **8** | **Path 6: Multi-Replica Concurrency (`SKIP LOCKED`)** | Scales `order-service` to `3` replicas, discovers 3 host ports, fires 5 concurrent orders (1 unit each) across replicas -> orders 4–8 `CONFIRMED`, stock drops `78 -> 73`, zero duplicate `event_id`s published on `order-events` / `inventory-events`, Prometheus DNS SD discovers all 3 replicas. Replicas stay at 3 until Section 19 so counters persist for Section 13. |
| **9** | **Path 7: Kafka Outage & Outbox Self-Heal** | Stops Kafka, places Order 9 (accepted via ACID outbox), samples outbox gauges every 5s (`unpublished >= 1`, `oldest_age > 10s`, `publish_failures >= 1`). Restarts Kafka, verifies backlog drains to `0`, age returns `<= 5s`, Order 9 reaches `CONFIRMED`, and runs the **outbox delivery invariant** on all 3 outboxes. |
| **10** | **RED Metrics Load Burst** | Sends 150 GET requests (`50` each to `order-service`, `inventory-service` `/inventory/1`, `notification-service` `/notifications/1`), asserts 0 non-2xx responses, non-zero HTTP rate, and `db_connections` reported. |
| **11** | **Notification Service Idempotency** | Fetches an existing `event_id` from `notification-db.processed_events` (`ORDER BY process_at ASC`), replays `OrderConfirmed` for Order 1, verifies skip log and unchanged row counts in `notifications` and `processed_events`. |
| **12** | **Retry/DLQ Metrics, P95 & Cardinality** | Asserts `status="retry" >= 3`, `status="dlq" >= 2`, `kafka_dlq_messages_total >= 2`, computable HTTP P95 latency, templated route `/notifications/:id`, and zero raw numeric IDs in Prometheus `route` labels. |
| **13** | **Business Funnel & Domain Ownership** | Verified before restarting `payment-service` (preserving in-memory counters) for Orders 1–9: `orders_created_total = 9`, `CONFIRMED = 7`, `CANCELLED = 2`, `inventory_rejections_total = 1`, `payments_processed_total` (`SUCCEEDED = 7`, `FAILED = 1`). Confirms each counter is only exposed by its owning Prometheus job, reconciles against Postgres counts (including zero orders with `> 1` payment row), and confirms stock is `72`. |
| **14** | **Prometheus Alert Rules** | Verifies all `5` alerting rules are loaded from `alert_rules.yml` and `DLQMessageDetected` fired (via `max_over_time(ALERTS[1h])`). Optionally tests `OutboxStuck` when `RUN_OUTBOX_ALERT=1`. |
| **15** | **Path 8: Payment Service Down -> Consumer Lag** | Snapshots baseline Kafka lag, stops `payment-service`, places an order, verifies order pauses in `AWAITING_PAYMENT` and lag spikes above baseline. Restarts `payment-service`, verifies order reaches `CONFIRMED` and lag drains back to baseline. |
| **16** | **Oversell / Stock Contention** | Fires $\lfloor \text{stock}/20 \rfloor + 3$ concurrent orders of 20 units across replicas -> asserts exactly $\lfloor \text{stock}/20 \rfloor$ confirm, the rest cancel, and stock equals $\text{before} - 20 \times \text{confirmed}$ (never negative). |
| **17** | **Validation, Unknown Product & Payment Boundary** | Rejects malformed JSON, empty items, zero/negative quantity, and negative price with HTTP 4xx (zero orders created). Verifies unknown `product_id = 9999` cancels cleanly without touching stock. Verifies payment boundary: `1000.00` confirms, `1000.01` declines and asynchronously restores stock (`stock_b - 1`). |
| **17b** | **Global Outbox Delivery Invariant** | Re-runs `expect_published_on_topic` across `order-db`, `inventory-db`, and `payment-db` after all chaos and contention tests to guarantee zero lost outbox events. |
| **18–19** | **Log Sweep & Scale-Down** | Asserts zero `panic`/`fatal` lines across all 4 services, prints structured `"level":"(ERROR|FATAL)"` counts for review, and scales `order-service` back down to `1` replica. |

---

## Regressions This Suite Guards Against

- **Lost outbox events during broker outages:** Catches fire-and-forget Kafka writers (`RequiredAcks` misconfiguration) marking outbox rows `published = true` while Kafka is unreachable (Section 9 & 17b).
- **Double-charging on stale/replayed events:** Catches event-only deduplication gaps where a new `event_id` triggers a duplicate charge for the same `order_id` (Section 6 & 13).
- **Silent DLQ drops:** Catches consumers incrementing DLQ metrics without actually writing the quarantined payload to `dead-letter-events` (Section 7).
- **Invalid order payloads:** Catches missing request validation allowing negative prices/quantities or stock inflation (Section 17).
- **Unloaded Prometheus alerts or metric label leaks:** Catches missing rule mounts and raw IDs leaking into Prometheus `route` labels (Section 12 & 14).

---

## Known Gaps (Not Yet Covered)

- **Distributed tracing verification:** End-to-end trace check confirming one Jaeger trace ID spans `POST /orders` across all 4 services and the outbox `traceparent` hop.
- **Mid-processing consumer crash:** Hard-killing (`docker kill`) a consumer between Postgres transaction commit and Kafka offset commit to test crash-window redelivery live.
- **DLQ write failure handling:** Consumers currently still commit the Kafka offset if writing to `dead-letter-events` fails; fixing that requires an application-level design change rather than a test assertion.

---

## Reading the Output

Each assertion prints `PASS <name>` or `FAIL <name> (expected: ... | got: ...)`, ending with `RESULT: X passed, Y failed`. Because the script does not abort on the first failure, treat the **earliest `FAIL` in a chain** as the root cause—downstream counter or stock mismatches in later sections are usually fallout from an earlier failure.