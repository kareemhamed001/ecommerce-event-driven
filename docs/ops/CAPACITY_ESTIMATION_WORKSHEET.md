# Capacity Estimation Worksheet (10k / 100k / 1M MAU)

Date: 2026-02-24  
Scope: Event-driven ecommerce workflow in this repository (Order → Inventory → Payment → Shipping → Notification)

Use this worksheet to convert product assumptions into:

- API load (RPS, concurrency)
- Kafka event throughput
- initial infrastructure sizing targets

> These numbers are **starting targets**, not guarantees. Validate with load tests and adjust monthly.

---

## 1) Input Assumptions

Set these assumptions first (edit as your business changes):

| Variable                                |                   Symbol | Value used here | Notes                                                |
| --------------------------------------- | -----------------------: | --------------: | ---------------------------------------------------- |
| Monthly active users                    |                    `MAU` |  Scenario-based | 10k / 100k / 1M                                      |
| Daily active ratio                      |              `dau_ratio` |            0.25 | `DAU = MAU * dau_ratio`                              |
| Peak-hour active ratio (of DAU)         |             `peak_ratio` |            0.15 | Users active in busiest hour                         |
| Requests per active user in peak hour   | `req_per_user_peak_hour` |              12 | Mix of read + write requests                         |
| Burst/safety factor                     |          `safety_factor` |               3 | Headroom for spikes                                  |
| Order-write share of total API requests |            `order_share` |            0.06 | Approx. percent hitting order creation path          |
| Events produced per order across flow   |       `events_per_order` |               5 | orders, inventory, payments, shipping, notifications |
| Avg API response time (seconds)         |             `avg_resp_s` |            0.25 | For concurrency estimate                             |

### Input Number Dictionary (What Each Value Means)

| Input                    |  Default | Description                                               | Why this default                                                 | When to change                                                                   |
| ------------------------ | -------: | --------------------------------------------------------- | ---------------------------------------------------------------- | -------------------------------------------------------------------------------- |
| `MAU`                    | Scenario | Monthly active users to model demand tiers.               | Gives business-level growth stages (10k, 100k, 1M).              | Change whenever growth forecast changes.                                         |
| `dau_ratio`              |     0.25 | Fraction of MAU active on a typical day.                  | Reasonable seed for consumer ecommerce without daily habit.      | Increase if product has frequent daily usage; decrease if occasional usage.      |
| `peak_ratio`             |     0.15 | Fraction of DAU active during busiest hour.               | Captures intraday concentration and campaign traffic clustering. | Raise for flash sales/strong time-zone spikes; lower for flatter traffic.        |
| `req_per_user_peak_hour` |       12 | Avg API requests per peak-hour active user.               | Includes browsing + checkout interactions in one blended value.  | Raise if pages are chatty or polling-heavy; lower with caching/BFF optimization. |
| `safety_factor`          |        3 | Headroom multiplier over modeled base peak RPS.           | Provides burst and incident margin for production planning.      | Use 2 for stable traffic, 4–5 for uncertain/new launches.                        |
| `order_share`            |     0.06 | Share of total API traffic that is order-creation writes. | Most traffic is read-heavy; writes are a smaller fraction.       | Increase for checkout-focused apps; decrease for catalog-heavy behavior.         |
| `events_per_order`       |        5 | Avg events emitted per successful order lifecycle.        | Maps this repo’s core flow topics end-to-end.                    | Increase if you add fraud, loyalty, analytics, or compensation events.           |
| `avg_resp_s`             |    0.25s | Mean API response time used for concurrency estimate.     | Conservative target for responsive APIs under moderate load.     | Increase if heavy sync work exists; decrease after optimization/caching.         |

---

## 2) Formulas

Use these formulas directly in a sheet:

- `DAU = MAU * dau_ratio`
- `PeakUsers = DAU * peak_ratio`
- `BaseRPS = (PeakUsers * req_per_user_peak_hour) / 3600`
- `PlannedRPS = BaseRPS * safety_factor`
- `OrderRPS = PlannedRPS * order_share`
- `EventRatePerSec = OrderRPS * events_per_order`
- `Concurrency = PlannedRPS * avg_resp_s`

Optional sizing helpers:

- `OrderReplicas = ceil(OrderRPS / (order_replica_capacity_rps * target_utilization))`
- `ConsumerReplicas = ceil(EventRatePerSec / (consumer_capacity_eps * target_utilization))`

Recommended utilization target for planning: `0.65` to `0.70`.

### Output Field Dictionary (What Each Computed Number Represents)

| Output            | Description                                           | Primary use                                       |
| ----------------- | ----------------------------------------------------- | ------------------------------------------------- |
| `DAU`             | Daily active users inferred from MAU behavior.        | Sets daily system activity expectation.           |
| `PeakUsers`       | Users concurrently active during busiest hour window. | Converts user forecast into peak demand.          |
| `BaseRPS`         | Unbuffered request rate before safety headroom.       | Baseline for core service throughput.             |
| `PlannedRPS`      | Capacity-planning request rate after safety factor.   | Inputs HTTP autoscaling and API budgets.          |
| `OrderRPS`        | Writes hitting order creation pipeline.               | Sizes order DB write path and outbox throughput.  |
| `EventRatePerSec` | Event production/consumption load per second.         | Sizes Kafka partitions and consumer replicas.     |
| `Concurrency`     | Approximate in-flight request count.                  | Sizes worker pools, connection pools, and limits. |

---

## 3) Scenario Outputs (Calculated)

Using the defaults above:

| Metric                        | 10k MAU | 100k MAU |  1M MAU |
| ----------------------------- | ------: | -------: | ------: |
| DAU                           |   2,500 |   25,000 | 250,000 |
| PeakUsers                     |     375 |    3,750 |  37,500 |
| BaseRPS                       |    1.25 |    12.50 |  125.00 |
| PlannedRPS (x3)               |    3.75 |    37.50 |  375.00 |
| OrderRPS (6%)                 |    0.23 |     2.25 |   22.50 |
| EventRatePerSec (x5)          |    1.13 |    11.25 |  112.50 |
| API Concurrency (`RPS*0.25s`) |    0.94 |     9.38 |   93.75 |

Interpretation:

- `PlannedRPS` drives HTTP/API scale.
- `EventRatePerSec` drives Kafka partitions + consumer scaling.
- `Concurrency` is useful for connection pools and worker sizing.

---

## 4) Target Infra Numbers (Starting Point)

### Service capacity assumptions used for sizing

- Order service effective capacity per replica: `8 RPS` at p95 target.
- Event consumer effective capacity per replica: `40 events/sec`.
- Target utilization: `65%`.
- Minimum HA floor in production: `2 replicas` per service.

### Sizing Constants Explained

| Constant                     | Value | Description                                                                   | Tuning guidance                                          |
| ---------------------------- | ----: | ----------------------------------------------------------------------------- | -------------------------------------------------------- |
| `order_replica_capacity_rps` |     8 | Sustainable order-write throughput per service replica at target p95 latency. | Replace with measured load-test throughput per replica.  |
| `consumer_capacity_eps`      |    40 | Sustainable consumer processing rate per replica.                             | Re-measure by topic because handler complexity differs.  |
| `target_utilization`         |  0.65 | Planned utilization ceiling before scaling.                                   | Keep 0.6–0.7 for predictable latency and failure margin. |
| `min_replicas`               |     2 | Minimum replica count for basic availability.                                 | Use 3+ across zones for stricter HA/SLA targets.         |

### Recommended initial targets by MAU tier

| Component                                          | 10k MAU                           | 100k MAU                          | 1M MAU                                 |
| -------------------------------------------------- | --------------------------------- | --------------------------------- | -------------------------------------- |
| Order service replicas                             | 2                                 | 2                                 | 5                                      |
| Inventory service replicas                         | 2                                 | 2                                 | 5                                      |
| Payment service replicas                           | 2                                 | 2                                 | 5                                      |
| Shipping service replicas                          | 2                                 | 2                                 | 5                                      |
| Notification service replicas                      | 2                                 | 2                                 | 5                                      |
| Kafka brokers                                      | 3 (2 vCPU, 4 GB each)             | 3 (4 vCPU, 8 GB each)             | 5 (8 vCPU, 16 GB each)                 |
| Topic partitions (`orders`,`inventory`,`payments`) | 3 each                            | 6 each                            | 12 each                                |
| Topic partitions (`shipping`,`notifications`)      | 3 each                            | 4 each                            | 8 each                                 |
| Order DB (PostgreSQL)                              | 2 vCPU / 4 GB / 100 GB            | 4 vCPU / 8 GB / 200 GB            | 8 vCPU / 32 GB / 1 TB + 1 read replica |
| Inventory DB (PostgreSQL)                          | 2 vCPU / 4 GB / 100 GB            | 4 vCPU / 8 GB / 200 GB            | 8 vCPU / 16 GB / 500 GB                |
| Payment DB (PostgreSQL)                            | 2 vCPU / 4 GB / 100 GB            | 4 vCPU / 8 GB / 200 GB            | 8 vCPU / 32 GB / 1 TB + 1 read replica |
| Shipping DB (MongoDB)                              | 3-node RS, 2 vCPU / 4 GB / 100 GB | 3-node RS, 4 vCPU / 8 GB / 200 GB | 3-node RS, 8 vCPU / 16 GB / 500 GB     |
| Notification DB (MongoDB)                          | 3-node RS, 2 vCPU / 4 GB / 100 GB | 3-node RS, 4 vCPU / 8 GB / 200 GB | 3-node RS, 8 vCPU / 16 GB / 500 GB     |

Connection pool seed values:

- 10k: `max_open_conns = 30` per PostgreSQL-backed service
- 100k: `max_open_conns = 60`
- 1M: `max_open_conns = 120`

### Infrastructure Number Dictionary (How to Read the Table)

| Number group                           | Description                                            | Why it appears                                                                            |
| -------------------------------------- | ------------------------------------------------------ | ----------------------------------------------------------------------------------------- |
| Kafka brokers `3` / `5`                | Broker cluster size per tier.                          | `3` is production minimum quorum baseline; `5` adds throughput + fault margin at 1M tier. |
| Broker CPU/RAM values                  | Per-broker compute/memory targets.                     | Scales for partition leadership, replication, and IO buffering load.                      |
| Partitions `3/6/12` (core topics)      | Parallelism level for `orders`,`inventory`,`payments`. | Increases consumer scalability and reduces hot partitions as event rate rises.            |
| Partitions `3/4/8` (downstream topics) | Parallelism for `shipping`,`notifications`.            | Lower than core write path because these are typically less critical to checkout latency. |
| DB vCPU/RAM/Storage                    | Initial node size and storage budget by tier.          | Matches write/read growth and index memory footprint expectations.                        |
| Read replica at 1M                     | Additional read capacity + isolation.                  | Protects primary from analytics/reporting read pressure.                                  |
| Connection pools `30/60/120`           | Max open DB connections per service instance baseline. | Keeps DB protected from connection storms while scaling app concurrency.                  |

---

## 5) Spreadsheet Template (Copy/Paste)

Paste into a sheet and replace input cells as needed.

| Field              | Formula                                    |
| ------------------ | ------------------------------------------ |
| `DAU`              | `=MAU*dau_ratio`                           |
| `PeakUsers`        | `=DAU*peak_ratio`                          |
| `BaseRPS`          | `=(PeakUsers*req_per_user_peak_hour)/3600` |
| `PlannedRPS`       | `=BaseRPS*safety_factor`                   |
| `OrderRPS`         | `=PlannedRPS*order_share`                  |
| `EventRatePerSec`  | `=OrderRPS*events_per_order`               |
| `Concurrency`      | `=PlannedRPS*avg_resp_s`                   |
| `OrderReplicas`    | `=ROUNDUP(OrderRPS/(8*0.65),0)`            |
| `ConsumerReplicas` | `=ROUNDUP(EventRatePerSec/(40*0.65),0)`    |

---

## 6) Validation Plan (Required Before Production)

For each MAU tier:

1. Run 30-minute baseline load at `PlannedRPS`.
2. Run 15-minute stress at `1.5x PlannedRPS`.
3. Track p95/p99 latency, error rate, consumer lag, and DB saturation.
4. Inject failures (broker restart, DB failover, consumer restart).
5. Adjust replicas/partitions/DB size using observed bottleneck, not assumptions.

Validation number notes:

- `30 minutes` baseline is long enough to capture normal queueing/caching behavior.
- `15 minutes` stress is enough to expose saturation without excessive test cost.
- `1.5x` planned load checks burst resilience beyond nominal headroom.
- p95/p99 are used because averages can hide tail latency failures.

---

## 7) Guardrails and Re-estimation Triggers

Re-run this worksheet when any of these changes by >20%:

- DAU ratio
- Peak-hour behavior
- Checkout conversion/order share
- Event payload size
- p95 latency SLO

Also re-run after major architecture changes (new services, new sync dependencies, new read models).

Why `>20%` trigger:

- Smaller drift is often absorbed by existing headroom.
- Beyond 20%, nonlinear bottlenecks (DB locks, partition hot spots, consumer lag) become more likely.
