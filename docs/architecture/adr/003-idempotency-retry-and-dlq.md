# ADR 003: Idempotency, Retry, and Dead Letter Policy

Date: 2026-02-24
Status: Accepted
Owners: Architecture Owner, Platform Owner

## Context

At-least-once delivery semantics can produce duplicate processing and poison-message loops. Not all services currently enforce a unified handling policy.

## Decision

All side-effect consumers must implement:

- Inbox/idempotency table keyed by event_id.
- Bounded retry policy with exponential backoff.
- Dead-letter topic after retry exhaustion.
- Structured failure logs with correlation metadata.

Default retry policy:

- max_retries: 5
- initial_backoff: 250ms
- multiplier: 2.0
- max_backoff: 10s

## Consequences

### Positive

- Prevents duplicate side effects under rebalance/replay.
- Contains poison messages without halting normal flow.
- Improves reliability and operator control.

### Negative / Trade-offs

- Additional storage and operational complexity.
- Requires careful observability for retry behavior.

## Alternatives Considered

1. Manual replay only without DLQ.
2. Unlimited retries.
3. Exactly-once processing assumptions.

## Rollout Plan

- Add shared retry policy config.
- Add inbox table per service with side effects.
- Add DLQ publish path and monitoring.

## Validation

- Replay tests show no duplicate side effects.
- Poison message reaches DLQ after max retries.
- Retry and DLQ metrics visible in dashboards.
