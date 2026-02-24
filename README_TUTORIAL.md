# Architect + Backend Engineer Tutorial

A practical tutorial for learning how to design, build, and scale an event-driven ecommerce system like this one.

This guide is written for two roles at once:

- **System Architect** (system boundaries, trade-offs, reliability, scalability)
- **Backend Engineer** (implementation, contracts, consistency, operability)

---

## Table of Contents

1. [Who This Is For](#who-this-is-for)
2. [How to Think Before Coding](#how-to-think-before-coding)
3. [Architecture You Should Know](#architecture-you-should-know)
4. [Distributed Systems Theory You Must Master](#distributed-systems-theory-you-must-master)
5. [Concepts Mapped to This Repository](#concepts-mapped-to-this-repository)
6. [Capacity Planning: Estimating Number of Users](#capacity-planning-estimating-number-of-users)
7. [Step-by-Step Learning Path (90 Days)](#step-by-step-learning-path-90-days)
8. [Hands-On Labs in This Project](#hands-on-labs-in-this-project)
9. [Production Readiness Checklist](#production-readiness-checklist)
10. [Common Mistakes and How to Avoid Them](#common-mistakes-and-how-to-avoid-them)

---

## Who This Is For

Use this tutorial if you want to move from “I can code services” to “I can design production systems.”

By the end, you should be able to:

- design event-driven flows with clear service boundaries,
- reason about consistency and failure handling,
- estimate traffic and capacity from business inputs,
- and explain architectural decisions with confidence.

---

## How to Think Before Coding

Start with this sequence every time:

1. **Business outcomes**
   - What value is delivered? (e.g., successful order fulfillment)
   - What is critical? (e.g., never double-charge)

2. **User journeys**
   - Create order → reserve stock → pay → ship → notify.

3. **System invariants**
   - Inventory cannot go negative.
   - Payment side effects must be idempotent.
   - Order state transitions must be valid.

4. **Non-functional requirements (NFRs)**
   - Availability target, latency target, data correctness, recovery objectives.

5. **Failure modes first**
   - What if Kafka is down?
   - What if consumer retries duplicate messages?
   - What if DB transaction succeeds but publish fails?

If you design failure handling first, your architecture becomes production-grade naturally.

---

## Architecture You Should Know

### 1) Domain-Driven Design (DDD) and Bounded Contexts

- Split domains by language and ownership: Order, Inventory, Payment, Shipping, Notification.
- Each service owns its model and persistence.
- Avoid shared database schemas across services.

### 2) Event-Driven Architecture (EDA)

- Services communicate through immutable events.
- Producers emit facts; consumers react independently.
- Enables loose coupling and independent scaling.

### 3) Saga Pattern (Choreography)

- Long-running business process across services.
- Each step emits the next event.
- Compensations handle failure paths where needed.

### 4) Clean / Layered Architecture

Typical layers per service:

- `domain`: business rules
- `application`: use cases
- `infra`: DB, Kafka, frameworks
- `interfaces`: HTTP/message handlers (where applicable)

### 5) API + Event Contract Design

- Version your events (`version`, `type`, `source`, `occurred_at`).
- Keep contracts explicit and backward compatible.
- Prefer additive changes; avoid breaking event consumers.

---

## Distributed Systems Theory You Must Master

### Consistency and Availability

- CAP theorem (trade-offs under partition).
- Strong vs eventual consistency.
- Read-your-writes and monotonic read expectations.

### Messaging and Delivery Semantics

- At-most-once, at-least-once, exactly-once (practical limits).
- Why most production systems use at-least-once + idempotency.

### Idempotency

- Same message processed multiple times should produce one effect.
- Use unique event IDs + processed-event store.

### Outbox Pattern

- Solve dual-write problem:
  - Write business record and outbox event in one DB transaction.
  - Relay publishes reliably from outbox.

### Retry and Backoff

- Exponential backoff + jitter.
- Retry only transient failures.
- Route poison messages to DLQ.

### Observability

- Structured logs, metrics, traces.
- Correlation IDs across services.
- SLI/SLO/error budgets.

### Scalability Mechanics

- Partitioning strategy and message keys.
- Consumer group horizontal scaling.
- Backpressure and load shedding.

---

## Concepts Mapped to This Repository

### Service topology

- `services/order-service`
- `services/inventory-service`
- `services/payment-service`
- `services/shipping-service`
- `services/notification-service`

### Shared platform modules

- Event definitions: `pkg/kafka/events`
- Topic constants: `pkg/kafka/topics`
- Kafka client wrapper: `pkg/kafka/client`

### Architecture and standards docs

- Architecture roadmap: `docs/architecture/SEPARATION_ROADMAP.md`
- ADRs: `docs/architecture/adr/`
- Engineering standards: `docs/engineering/ENGINEERING_STANDARDS.md`
- Metrics baseline: `docs/ops/BASELINE_METRICS.md`

### Patterns present in codebase

- Event-driven communication via Kafka topics (`orders`, `inventory`, `payments`, `shipping`, `notifications`).
- Layered internals in each service (`application`, `domain`, `infra`, etc.).
- Outbox/idempotency patterns documented and implemented in key flows.

---

## Capacity Planning: Estimating Number of Users

Never estimate from intuition alone. Convert business assumptions into technical load.

For a concrete, spreadsheet-ready worksheet with precomputed 10k/100k/1M MAU scenarios, see:

- `docs/ops/CAPACITY_ESTIMATION_WORKSHEET.md`

### Step 1) Start from product assumptions

Define:

- `MAU`: monthly active users
- `DAU`: daily active users
- `peak_hour_ratio`: fraction of DAU active during peak hour
- `actions_per_user_peak_hour`: average key actions in peak hour

Example assumptions:

- `MAU = 1,000,000`
- `DAU = 200,000`
- `peak_hour_ratio = 0.12`
- `actions_per_user_peak_hour = 1.8`

### Step 2) Convert to request rate

Peak active users in peak hour:

$$
PeakUsers = DAU \times peak\_hour\_ratio
$$

Peak requests per second:

$$
RPS = \frac{PeakUsers \times actions\_per\_user\_peak\_hour}{3600}
$$

With above values:

$$
PeakUsers = 200,000 \times 0.12 = 24,000
$$

$$
RPS = \frac{24,000 \times 1.8}{3600} = 12\ RPS
$$

Now add burst/safety factor (2x to 5x):

- Planned peak RPS: `24` to `60` RPS.

### Step 3) Estimate concurrency

Use Little’s law approximation:

$$
Concurrency \approx RPS \times AvgResponseTime(seconds)
$$

If API response time is `250ms = 0.25s` and planned `60 RPS`:

$$
Concurrency \approx 60 \times 0.25 = 15
$$

### Step 4) Estimate event throughput for Kafka

For each business action, count produced events.

If each order causes ~4 downstream events on average:

$$
EventRate \approx OrderRPS \times events\_per\_order
$$

At `60 order RPS`:

$$
EventRate \approx 60 \times 4 = 240\ events/sec
$$

Then size partitions/consumers so sustained throughput is above peak with headroom.

### Step 5) Storage growth estimation

$$
DailyStorage \approx events/day \times avg\_event\_size \times replication\_factor
$$

Always estimate with p95/p99 load, not only average load.

### Step 6) Validate with load tests

- Baseline test (steady load)
- Stress test (above expected peak)
- Soak test (long duration)
- Failure-injection test (broker/db outages)

---

## Step-by-Step Learning Path (90 Days)

### Phase 1 (Weeks 1–3): Fundamentals

- HTTP, REST semantics, DB transactions, indexing.
- Kafka basics: topics, partitions, consumer groups, offsets.
- Go concurrency patterns (contexts, cancellation, worker pools).

### Phase 2 (Weeks 4–6): Architecture Core

- DDD, bounded contexts, aggregate boundaries.
- Event schema design + versioning strategy.
- Outbox + idempotent consumer implementation.

### Phase 3 (Weeks 7–9): Reliability and Operations

- Retries, DLQ, timeout budgets, circuit breakers.
- Observability design: logs, metrics, traces, correlation IDs.
- Runbooks and incident response drills.

### Phase 4 (Weeks 10–12): Scale and Governance

- Capacity planning and bottleneck analysis.
- Backpressure, partition strategy, rebalancing impact.
- ADR writing and architectural review communication.

---

## Hands-On Labs in This Project

### Lab 1: Trace one order end-to-end

- Run all services.
- Create one order.
- Follow events across all topics.
- Document state transitions and timings.

### Lab 2: Verify idempotency behavior

- Replay a known event ID.
- Confirm no duplicate side effects.
- Record where deduplication is stored.

### Lab 3: Outbox failure simulation

- Simulate broker unavailability.
- Verify business transaction commits.
- Verify outbox relay publishes when broker returns.

### Lab 4: Capacity worksheet

- Build a sheet with assumptions and formulas from this tutorial.
- Produce scenarios for `10k`, `100k`, `1M` MAU.
- Convert to RPS, event rate, consumer count, and storage growth.

---

## Production Readiness Checklist

Before calling the system production-ready, confirm:

- [ ] Clear service boundaries and ownership.
- [ ] Contract versioning policy for all events.
- [ ] Idempotency for all state-changing consumers.
- [ ] Outbox or equivalent guarantee for dual-write paths.
- [ ] Retry + DLQ + poison message handling.
- [ ] Dashboards for latency, errors, consumer lag, and throughput.
- [ ] Alerting tied to SLOs, not only host metrics.
- [ ] Capacity model reviewed and load-tested.
- [ ] Security baseline (authn/authz, secrets, encryption, audit).
- [ ] Disaster recovery expectations documented.

---

## Common Mistakes and How to Avoid Them

1. **Designing from technology, not business invariants**
   - Fix: define critical invariants first.

2. **Assuming “exactly once” everywhere**
   - Fix: implement idempotency with explicit dedup keys.

3. **Shared DB across microservices**
   - Fix: enforce data ownership by bounded context.

4. **No schema evolution policy**
   - Fix: version events and keep changes backward compatible.

5. **No failure testing**
   - Fix: regularly run outage and replay drills.

---

## How to Use This Tutorial with the Repo

1. Read this tutorial once from top to bottom.
2. Open `docs/architecture/adr/` and map each ADR to code.
3. Run the full system and perform Labs 1–4.
4. Write one new ADR for a trade-off you discover.
5. Re-estimate capacity monthly as product behavior changes.

If you can explain your choices in terms of invariants, trade-offs, and failure handling, you are thinking like an architect—not only a coder.
