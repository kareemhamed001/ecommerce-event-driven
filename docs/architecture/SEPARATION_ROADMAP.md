# Production Refactor Strategy (Separation of Concerns)

## Goal

Transform this project from MVP architecture into a production-grade platform with strict separation of concerns, reliable event contracts, resilient processing, and operational excellence.

## Target Outcomes (Measurable)

- 100% of services follow the same layered architecture and dependency direction.
- 100% of cross-service events use versioned, typed envelope contracts.
- 100% of side-effect consumers use inbox/idempotency strategy.
- p95 end-to-end order workflow trace visibility across services.
- Change failure rate below 15% with rollback playbooks.

## Architecture Principles (Non-Negotiable)

1. Dependency rule: interfaces -> application -> domain; infra only implements ports.
2. Domain purity: no framework, network, DB, or broker types in domain.
3. Explicit workflows: saga/process transitions modeled as state machines.
4. Contract-first messaging: event versioning and compatibility tests are mandatory.
5. Observable-by-default: logs, traces, metrics, and health probes included in every service.

## Required Architectural Patterns

- Hexagonal/Clean Architecture per service.
- Transactional outbox for command-side event producers.
- Inbox/idempotent consumer pattern for side-effect consumers.
- Saga orchestration/choreography with explicit state transition policy.
- Repository + Unit of Work abstraction for transactional boundaries.
- API DTO-to-command mapping at interface boundary.
- Retry with backoff + DLQ for poison messages.
- Contract testing for every producer/consumer pair.

## Standard Service Structure

- cmd/main.go
- internal/bootstrap
- internal/domain/{entities,valueobjects,services,errors}
- internal/application/{commands,queries,handlers,ports}
- internal/interfaces/{http,kafka}
- internal/infra/{persistence,messaging,observability,config}
- migrations
- tests/{unit,integration,contract}

## Workstreams

### 1) Architecture & Code Organization

- Create shared architectural template and lint rules for import boundaries.
- Refactor each service to common package layout.
- Remove legacy/dead adapters after migration.

### 2) Domain & Application Refactor

- Extract business rules from handlers/consumers into application handlers and domain services.
- Define aggregate state transitions for order, reservation, payment, shipment.
- Add invalid-transition guards and version-safe updates.

### 3) Event Contracts & Messaging Reliability

- Introduce envelope fields: event_id, event_type, event_version, occurred_at, producer, correlation_id, causation_id.
- Introduce per-event compatibility policy (backward-compatible by default).
- Add schema/contract tests in CI.
- Apply retry policy, DLQ topics, and poison-message telemetry.

### 4) Data & Migration Discipline

- Adopt migration tooling and immutable migration history.
- Separate read/write concerns where needed for query scalability.
- Standardize inbox/outbox table semantics and retention windows.

### 5) Operability & Security

- Structured JSON logging with correlation_id propagation.
- OpenTelemetry traces across HTTP->Kafka->consumer.
- Prometheus metrics + alerts for lag, failures, latency, retries.
- Secrets and config hardening (no insecure defaults in production profile).

## Phased Delivery Plan (8-10 Weeks)

## Phase 0: Baseline & Governance (Week 1)

- Create ADRs for architecture, contracts, retries, idempotency.
- Define coding standards, branch strategy, and quality gates.
- Establish baseline metrics: latency, failure rate, duplicate processing.

Exit Criteria:

- ADR set approved.
- CI quality gates active.

## Phase 1: Foundation Refactor (Weeks 2-3)

- Introduce common service skeleton in all services.
- Move wiring into bootstrap layer.
- Add shared observability/config primitives.

Exit Criteria:

- All services compile with new structure.
- No behavior regression in smoke flows.

## Phase 2: Order Vertical Slice (Weeks 3-4)

- Refactor order workflow end-to-end into domain/application boundaries.
- Formalize order saga transitions and optimistic updates.
- Add contract tests for order->inventory.

Exit Criteria:

- State transition matrix tested.
- Order workflow has full trace coverage.

## Phase 3: Inventory + Payment (Weeks 5-6)

- Split product/reservation/payment rules into application/domain.
- Add consistent inbox pattern and retry handling.
- Isolate payment provider behind gateway port.

Exit Criteria:

- Idempotent processing validated under replay tests.
- Retry/DLQ behavior validated in integration tests.

## Phase 4: Shipping + Notification (Week 7)

- Replace generic payloads with typed events.
- Add idempotent shipment/notification handling.
- Add contract tests for payments->shipping and shipping->notifications.

Exit Criteria:

- No map-based cross-service payloads.
- Duplicate message scenario produces no duplicate side-effects.

## Phase 5: Production Hardening (Weeks 8-10)

- Performance/load testing and bottleneck tuning.
- Runbooks, SLOs, alerts, and incident playbooks.
- Canary and rollback strategy for production release.

Exit Criteria:

- SLO dashboards active.
- On-call runbooks validated by game-day exercise.

## Quality Gates (CI/CD)

- Unit test coverage threshold per service (start 70%, raise gradually).
- Contract tests required for event producers/consumers.
- Integration tests for critical saga paths.
- Static checks: formatting, lint, vulnerability scan, import boundary checks.
- Migration drift checks against ephemeral databases.

## Team Model (Suggested)

- Architecture owner: approves ADRs and boundary rules.
- Service owners: accountable for domain/application refactor.
- Platform owner: observability, CI/CD, shared libraries.
- QA owner: contract/integration test strategy and release confidence.

## Risks & Mitigations

- Risk: large-bang refactor destabilizes flow.
  - Mitigation: vertical slice migration, feature flags, strangler pattern.
- Risk: event contract changes break consumers.
  - Mitigation: versioned contracts + consumer-driven contract tests.
- Risk: timeline slip due to mixed feature/refactor work.
  - Mitigation: dedicate refactor capacity (30-40%) with strict scope control.

## Definition of Done (Per Service)

- Domain layer has no infra/framework imports.
- Application layer depends only on domain and ports.
- Interface adapters only translate transport DTOs to application commands/queries.
- Infra adapters implement ports and are integration-tested.
- Inbox/outbox/retry behavior verified by tests.
- Structured logs, traces, metrics, readiness/liveness are in place.
- Runbook and ownership docs are available.
