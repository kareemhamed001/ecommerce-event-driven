# Ecommerce Event-Driven Architecture Master Tutorial

This tutorial is a practical guide to master the architectural patterns implemented in this project.

It is written as a hands-on learning path, not just a reference. You will learn:

- why each pattern exists,
- where it appears in this codebase,
- when to use it in real systems,
- and how to evolve it for production scale.

---

## Table of Contents

1. [Learning Goals](#learning-goals)
2. [System Overview](#system-overview)
3. [Core Concepts and Patterns](#core-concepts-and-patterns)
   - [Event-Driven Architecture](#1-event-driven-architecture-eda)
   - [Choreography-Based Saga Flow](#2-choreography-based-saga-flow)
   - [Database per Service](#3-database-per-service)
   - [Transactional Outbox](#4-transactional-outbox)
   - [Idempotent Consumers](#5-idempotent-consumers)
   - [Kafka Consumer Groups and Partition Keys](#6-kafka-consumer-groups-and-partition-keys)
   - [Eventual Consistency](#7-eventual-consistency)
4. [Run the System End-to-End](#run-the-system-end-to-end)
5. [Pattern-by-Pattern Use Cases](#pattern-by-pattern-use-cases)
6. [Professional Design Tradeoffs](#professional-design-tradeoffs)
7. [Production Hardening Roadmap](#production-hardening-roadmap)
8. [Suggested Exercises to Master the Topics](#suggested-exercises-to-master-the-topics)

---

## Learning Goals

By the end of this tutorial you should be able to:

- design a Kafka-driven microservices workflow,
- separate bounded contexts with database-per-service,
- prevent dual-write bugs with the outbox pattern,
- make consumers safe under retries and duplicates,
- and reason about consistency in distributed systems.

---

## System Overview

This project models an ecommerce pipeline:

1. User sends `POST /orders` to Order Service.
2. Order Service stores order + outbox record.
3. Outbox relay publishes `OrderCreated` to Kafka.
4. Inventory Service reserves stock and emits `InventoryReserved`.
5. Payment Service processes payment and emits `PaymentProcessed`.
6. Shipping Service emits shipping events.
7. Notification Service persists and logs outgoing notifications.

### Services and Data Stores

- **Order Service** → PostgreSQL
- **Inventory Service** → Redis
- **Payment Service** → PostgreSQL
- **Shipping Service** → MongoDB
- **Notification Service** → MongoDB

This separation is intentional and is one of the most important patterns in the project.

---

## Core Concepts and Patterns

## 1) Event-Driven Architecture (EDA)

### What it is

Services communicate by publishing and consuming immutable events instead of calling each other directly.

### Why it matters

- Looser coupling between services
- Better scalability (independent throughput)
- Better resilience (temporary consumer outages don’t stop producers)

### Where it appears in this project

- Topics: `orders`, `inventory`, `payments`, `shipping`, `notifications`
- Event contracts live under `pkg/kafka/events`

### Real-world use case

Any workflow with independent domains and asynchronous steps:

- order fulfillment,
- payment orchestration,
- logistics,
- notifications.

---

## 2) Choreography-Based Saga Flow

### What it is

Each service reacts to events and emits the next event. No central orchestrator service.

### Why it matters

- Simple decentralized flow
- Each service owns a single domain step

### Cost

- Harder to reason about global process state
- Debugging cross-service timelines requires observability

### In this project

The order pipeline is a choreography saga where each service advances the process by consuming and publishing events.

---

## 3) Database per Service

### What it is

Each service owns its own persistence technology and schema.

### Why it matters

- Strong service autonomy
- No shared-schema coupling
- Independent scaling and release cycles

### In this project

- Orders and Payments use relational consistency (PostgreSQL)
- Inventory uses atomic counters/fast access (Redis)
- Shipping and Notifications use document/event style data (MongoDB)

### Use case mapping

- **PostgreSQL**: financial/transactional records, constraints, reporting joins
- **Redis**: high-throughput counters, reservations, short-lived state
- **MongoDB**: flexible event documents and append-like storage

---

## 4) Transactional Outbox

### Problem solved: Dual-write inconsistency

Without outbox, this can happen:

1. write order to DB succeeds,
2. publish to Kafka fails,
3. order exists but downstream services never see it.

### Pattern

Write business data and event to an `outbox_events` table in the same transaction, then a relay publishes pending outbox records.

### In this project

Order Service implements outbox to make order creation reliable.

### Why this is professional-grade

It turns a fragile distributed write into a deterministic workflow with retryable publishing.

---

## 5) Idempotent Consumers

### Problem solved: At-least-once delivery duplicates

Kafka consumers can reprocess messages after rebalance/restart.

### Pattern

Before applying side effects:

1. check if event ID was already processed,
2. if yes, skip safely,
3. if no, process and mark processed.

### In this project

- Inventory tracks processed IDs in Redis.
- Payment tracks processed IDs in PostgreSQL.

### Why it matters

Prevents double-reservation, double-charge, or duplicated downstream effects.

---

## 6) Kafka Consumer Groups and Partition Keys

### Consumer groups

A group enables horizontal scaling; each partition is processed by one consumer instance in the group.

### Message keys

Using `order_id` as key keeps all events for the same order in the same partition, preserving per-order ordering.

### In this project

- Group IDs are service-specific (e.g., `inventory-service-group`)
- Producer messages are keyed by order ID

---

## 7) Eventual Consistency

### What it means

State is not globally synchronized instantly across all services.

### Example in this project

Right after order creation, payment/shipping state may not exist yet. They appear as events propagate.

### How to design around it

- return accepted/created response with tracking IDs,
- build query views/read models if users need consolidated status,
- design UI for asynchronous updates.

---

## Run the System End-to-End

## 1) Start infrastructure

```bash
make setup
make topics
```

## 2) Run services (separate terminals)

```bash
make run-order
make run-inventory
make run-payment
make run-shipping
make run-notification
```

## 3) Create an order

```bash
curl -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user-123",
    "items": [
      {"product_id": "prod-1", "quantity": 2, "price": 10.5}
    ]
  }'
```

## 4) Inspect events

```bash
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic orders --from-beginning
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic inventory --from-beginning
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic payments --from-beginning
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic shipping --from-beginning
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic notifications --from-beginning
```

---

## Pattern-by-Pattern Use Cases

### Use Case A: “Never lose an order event”

Use **Transactional Outbox**.

### Use Case B: “Prevent duplicate stock deduction”

Use **Idempotent Consumers** + atomic reservation in Redis.

### Use Case C: “Scale payment processing independently”

Use **Consumer Group scaling** for payment service.

### Use Case D: “Store flexible shipping and notification metadata”

Use **MongoDB document storage** per service.

---

## Professional Design Tradeoffs

Every architecture choice has tradeoffs:

- **EDA** improves decoupling but adds observability and tracing complexity.
- **Choreography Saga** reduces central orchestration but can increase flow debugging cost.
- **Database-per-service** boosts autonomy but raises cross-service query complexity.
- **Outbox** improves reliability but adds relay component and operational logic.
- **Idempotency** increases safety but requires event ID conventions and storage overhead.

A senior design chooses these consciously based on reliability and scalability goals.

---

## Production Hardening Roadmap

To move from solid MVP to production-grade:

1. Add Dead Letter Topics and retry strategy per service.
2. Add schema registry or strict versioned event contracts.
3. Add distributed tracing (OpenTelemetry) with correlation IDs.
4. Add Prometheus metrics and alerting (lag, error rates, retries).
5. Add migration tooling (instead of runtime `CREATE TABLE IF NOT EXISTS`).
6. Add security hardening: authn/authz, secret management, TLS.
7. Add integration and contract test suites in CI.

---

## Suggested Exercises to Master the Topics

1. **Implement DLQ for payment failures**
   - Create `payments-dlq` topic
   - Route poisoned events after N retries

2. **Add Order Status Read Model**
   - Build a dedicated projection service that subscribes to all order lifecycle events
   - Serve `GET /orders/:id/status`

3. **Introduce Event Versioning**
   - Add `event_version` to all events
   - Keep backward compatibility in consumers

4. **Add Compensating Flow**
   - If payment fails, emit compensation event to release inventory

5. **Benchmark Throughput**
   - Load test with parallel order creation
   - Measure partition lag and consumer throughput

---

## Final Note

This project already demonstrates strong architectural direction.

If you master the patterns in this tutorial (especially outbox + idempotency + database-per-service), you’ll have the core foundation used in many real, high-scale event-driven systems.
