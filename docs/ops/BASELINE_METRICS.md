# Baseline Metrics and SLO Seed (Phase 0)

Date: 2026-02-24

## Purpose

Capture current baseline before major refactor so improvements are measurable.

## Core KPI Set

### Delivery KPIs

- Deployment frequency (per week)
- Lead time for change (commit to production)
- Change failure rate
- Mean time to recovery (MTTR)

### Workflow KPIs

- End-to-end order completion latency p50/p95/p99
- Order rejection ratio (insufficient stock)
- Payment failure ratio
- Duplicate event processing count

### Platform KPIs

- Consumer lag by topic/group
- Publish failure count by topic
- DB query latency p95 by service
- Service error rate by endpoint/handler

## Initial SLO Proposals

- Order HTTP availability: 99.9%
- End-to-end order workflow completion under 10s for 95th percentile
- Duplicate side-effect rate: < 0.1%
- Consumer lag recovery after rebalance: < 2 minutes

## Baseline Capture Plan

1. Add telemetry instrumentation hooks (logs/traces/metrics).
2. Run synthetic load for 30 minutes in staging-like environment.
3. Record baseline snapshot in this document.
4. Re-run at each major phase completion.

## Baseline Snapshot Template

- Date:
- Environment:
- Traffic profile:
- Order completion p95:
- Consumer lag max:
- Publish failures/hour:
- Duplicate events observed:
- Notes:
