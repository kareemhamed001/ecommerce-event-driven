# Architecture Review (Senior Architect)

Date: 2026-02-24
Scope: order-service, inventory-service, payment-service, shipping-service, notification-service, shared kafka/event packages.

## Executive Summary

The project is a strong MVP with working asynchronous flow and improved reliability foundations (outbox in order-service, idempotency in consumers). The main gap for production is **incomplete layer separation** and **inconsistent service boundaries**. Most business logic is still concentrated inside infrastructure adapters (HTTP handlers and Kafka consumers), which increases coupling and slows safe evolution.

Current maturity estimate:

- Functional architecture: 7/10
- Reliability baseline: 6.5/10
- Separation of concerns: 4.5/10
- Operability/production readiness: 5/10

## What Is Good Already

- Clear event-driven topology and topic naming.
- Transactional outbox in order-service.
- Consumer-group based scaling model.
- Basic idempotency in inventory/payment.
- Database-per-service ownership model.

## Critical Gaps (Priority Order)

1. Domain/Application layers are missing in most services

- Logic lives directly in infra (HTTP/Kafka), e.g. reservation outcome handling and shipping behavior.
- Result: hard to test business rules without transport/storage.

2. Contract governance for events is weak

- Shared event structs exist but without schema versioning or compatibility tests.
- Result: payload changes can silently break downstream services.

3. Inconsistent idempotency and delivery guarantees

- Inventory and payment track processed events; shipping and notification path is less strict.
- Result: duplicate side-effects remain possible under retries/rebalances.

4. Missing saga/process management abstraction

- Order lifecycle transitions are spread across services and ad-hoc handlers.
- Result: eventual consistency state machine is implicit, not explicit.

5. Missing production observability stack integration

- Logging exists but no structured logs, tracing context propagation, metrics, or alerting SLOs.

6. Configuration and bootstrapping are service-local and duplicated

- No shared bootstrap package for server setup, graceful shutdown, health probes, telemetry, and dependency wiring.

## Service-by-Service Findings

### Order Service

- Strengths: outbox + HTTP entrypoint + async status updates.
- Gaps:
  - Status transitions are not centralized into a domain policy object.
  - No optimistic concurrency/versioning for status updates.
  - HTTP layer owns request validation and orchestration directly.

### Inventory Service

- Strengths: migrated to PostgreSQL, product CRUD present, reservation transactional behavior present.
- Gaps:
  - Product/stock rules are in repository and HTTP handler, not application service.
  - No explicit reservation aggregate model/state transitions.

### Payment Service

- Strengths: idempotent event processing table and persistence.
- Gaps:
  - Payment success/failure logic is simulated directly in consumer.
  - No abstraction for payment gateway adapter.

### Shipping Service

- Strengths: clear consumer flow and persistence.
- Gaps:
  - Uses map-based notification payload in consumer (weak contract typing).
  - Idempotency strategy for shipment side-effects is incomplete.

### Notification Service

- Not deeply audited in this pass; should align with typed contracts + idempotency + retry/DLQ policy.

## Production-Grade Separation Target

Use consistent internal layout in every service:

- cmd/main.go
- internal/bootstrap/ # wiring only
- internal/domain/
  - entities/
  - valueobjects/
  - services/
  - errors/
- internal/application/
  - commands/
  - queries/
  - handlers/
  - ports/
- internal/interfaces/
  - http/
  - kafka/
- internal/infra/
  - persistence/postgres|mongo/
  - messaging/kafka/
  - observability/
  - config/
- migrations/
- tests/
  - unit/
  - integration/
  - contract/

Rules:

1. interfaces -> application -> domain direction only.
2. infra implements application ports; application never imports infra.
3. domain contains pure business rules and no framework dependencies.

## Event Contract Standards (Required)

- Add envelope fields to every event: event_id, event_type, event_version, occurred_at, producer, correlation_id, causation_id.
- Version topics/contracts with backward compatibility policy.
- Add contract tests per producer/consumer pair.
- Avoid anonymous map payloads for cross-service events.

## Data and Consistency Standards

- Keep outbox pattern where commands mutate state + publish intent.
- Use inbox table for consumer deduplication in all services handling side-effects.
- Define per-aggregate state machines (order, reservation, payment, shipment).
- Add dead-letter topic strategy with retry budget and poison-message handling.

## Operational Standards

- Structured logging (JSON) with correlation_id.
- OpenTelemetry traces across HTTP -> Kafka -> consumer chain.
- Prometheus metrics (consumer lag, publish failures, DB latency, status transition counts).
- Health/readiness endpoints with dependency checks.
- Graceful shutdown budgets and timeout policies standardized.

## Security & Hardening

- Validate all external payloads with explicit DTO validation.
- Centralize error mapping to avoid leaking internals.
- Use secrets manager or environment injection policy for credentials.
- Add SQL migration tooling and immutable migration history.

## Immediate Actions Recommended

1. Refactor one vertical slice end-to-end (Order lifecycle) to enforce target layering.
2. Introduce event envelope/versioning and contract tests.
3. Add shared bootstrap + observability package.
4. Add idempotent inbox pattern to shipping/notification.
5. Remove dead/legacy adapters after migration completion.

## Risks If Not Addressed

- Increased change failure rate as team/services scale.
- Hidden contract breaks between services.
- Hard incident triage due to weak observability and implicit workflows.
- Duplicate side-effects under retries and rebalances.
