# FoodPlatform

A distributed, event-driven microservices food ordering platform built with **Go**, **Apache Kafka**, and **PostgreSQL**. The system coordinates order processing across isolated services using a **Choreography-based Saga**, prevents dual-write anomalies with the **Transactional Outbox pattern**, and instruments cross-service flows with **OpenTelemetry**, **Prometheus**, and **Grafana**.

---

## Architecture Overview

```mermaid
flowchart TD
    Client([HTTP Client]) -->|POST /orders| Order[order-service :8080]

    Order -->|OrderCreated, OrderCancelled| OE[[order-events]]
    OE --> Inventory[inventory-service :8081]
    OE --> Notification[notification-service :8084]

    Inventory -->|InventoryReserved, InventoryRejected| IE[[inventory-events]]
    IE -->|reserved| Payment[payment-service :8082]
    IE -->|rejected| Order

    Payment -->|PaymentSucceeded, PaymentFailed| PE[[payment-events]]
    PE --> Order
```

### Services & Responsibilities

| Service | Port | Database | Primary Responsibility |
| :--- | :--- | :--- | :--- |
| **`order-service`** | `8080` | `order-db` (`5432`) | Order intake, state machine transitions (`PENDING`, `AWAITING_PAYMENT`, `CONFIRMED`, `CANCELLED`), and compensation triggers. |
| **`inventory-service`** | `8081` | `inventory-db` (`5433`) | Stock allocation, reservation validation, and stock restoration during saga compensation. |
| **`payment-service`** | `8082` | `payment-db` (`5434`) | Payment processing and simulated validation logic (amounts above `1000` fail). |
| **`notification-service`** | `8084` | `notification-db` (`5435`) | Terminal event sink persisting user alerts on order confirmation or cancellation. |

---

## Core Patterns & Design Decisions

### 1. Choreography-Based Saga
Services subscribe to Kafka topics and advance state independently without a centralized orchestrator:
* **Happy Path:** `OrderCreated` → `InventoryReserved` → `PaymentSucceeded` → `OrderConfirmed` → `Notification Created`
* **Payment Failure & Compensation:** `PaymentFailed` → `order-service` transitions to `CANCELLED` and emits `OrderCancelled` (`ReleaseInventory: true`) → `inventory-service` restores reserved stock → `notification-service` records a cancellation alert.
* **Inventory Rejection (Short-Circuit):** If requested quantity exceeds available stock, `inventory-service` emits `InventoryRejected` → `order-service` transitions to `CANCELLED` → `payment-service` is never invoked.

### 2. Transactional Outbox Pattern
To eliminate dual-write inconsistencies between PostgreSQL and Kafka, services **never publish directly to Kafka inside an HTTP handler or consumer transaction**:
* State changes and outbound event payloads are committed atomically to the service's local PostgreSQL database (`BEGIN ... COMMIT`).
* A background publisher polls unpublished rows from the local `outbox` table, produces messages to Kafka partitioned by `aggregate_key` (`order_id`) to preserve per-order ordering, and marks rows as `published = true`.

### 3. Consumer Idempotency & Dead-Letter Queues
* **Idempotent Consumers:** Kafka consumers handle at-least-once delivery safely by deduplicating incoming events before applying state mutations or compensations.
* **Retries & DLQ:** Transient failures are retried; poison-pill or repeatedly failing messages are routed to Dead-Letter Queues so a single malformed event cannot stall partition consumption.

### 4. Graceful Shutdown & Context Propagation
Each service traps `SIGINT` and `SIGTERM` via `signal.NotifyContext`:
* HTTP servers drain in-flight requests cleanly via `http.Server.Shutdown()` with a 5-second timeout.
* Kafka consumers and outbox pollers watch `ctx.Done()` to exit between message cycles without interrupting active transactions.
* PostgreSQL connection pools (`pgxpool.Pool`) close via `defer` only after background workers terminate.

### 5. Distributed Observability
* **Distributed Tracing:** OpenTelemetry propagates trace context across HTTP requests and Kafka message headers, exporting end-to-end saga spans to **Jaeger**.
* **Metrics & Dashboards:** Services expose **Prometheus** metrics visualized in **Grafana** dashboards for monitoring request latency, throughput, and event processing health.

---

## Tech Stack

* **Language:** Go 1.25.6
* **HTTP & Routing:** Gin
* **Messaging:** Apache Kafka (KRaft mode via `apache/kafka:latest`) & `segmentio/kafka-go`
* **Database:** PostgreSQL 16 (database-per-service)
* **DB Driver & Queries:** `jackc/pgx/v5`, `puddle/v2`, and `sqlc`
* **Observability:** OpenTelemetry, Jaeger, Prometheus, Grafana, and `log/slog`
* **Containerization:** Docker Compose

---

## Getting Started

### Prerequisites
* Docker & Docker Compose
* `curl`

### Run the Entire Platform

```bash
# 1. Clean previous runs and purge volumes
docker compose down -v

# 2. Build images and start all services, databases, Kafka, and telemetry stack
docker compose build --no-cache
docker compose up -d

# 3. Wait for database healthchecks and topic provisioning
sleep 25
docker compose ps
```

---

## Verification & Test Scenarios

The included `check.txt` script exercises all end-to-end saga flows:

### 1. Seed Inventory

```bash
curl -X POST localhost:8081/inventory \
  -H "Content-Type: application/json" \
  -d '{"product_id":1,"quantity":100}'
```

### 2. Happy Path

```bash
curl -X POST localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":1,"items":[{"product_id":1,"quantity":2,"unit_price":9.99}]}'

# Verify final status (expected: CONFIRMED)
docker exec -it order-db psql -U wreker -d order-db -c "SELECT id, status FROM orders WHERE id = 1;"
```

### 3. Payment Failure & Saga Compensation

```bash
# Total amount > 1000 triggers payment failure
curl -X POST localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":1,"items":[{"product_id":1,"quantity":2,"unit_price":600}]}'

# Verify order cancellation (expected: CANCELLED)
docker exec -it order-db psql -U wreker -d order-db -c "SELECT id, status FROM orders WHERE id = 2;"

# Verify inventory rollback (expected: 98)
docker exec -it inventory-db psql -U wreker -d inventory-db -c "SELECT available_quantity FROM inventory WHERE product_id = 1;"
```

### 4. Inventory Rejection (Out of Stock)

```bash
curl -X POST localhost:8080/orders \
  -H "Content-Type: application/json" \
  -d '{"customer_id":1,"items":[{"product_id":1,"quantity":9999,"unit_price":9.99}]}'

# Verify short-circuit cancellation (expected: CANCELLED)
docker exec -it order-db psql -U wreker -d order-db -c "SELECT id, status FROM orders WHERE id = 3;"

# Verify payment was never attempted (expected: 0 rows)
docker exec -it payment-db psql -U wreker -d payment-db -c "SELECT * FROM payments WHERE order_id = 3;"
```

---

## Roadmap

* [ ] **Telemetry Logging Completion:** Finish structured `log/slog` correlation with OpenTelemetry `trace_id`/`span_id` across all services and wire up centralized log aggregation.
