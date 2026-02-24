# ADR 002: Event Envelope and Contract Versioning

Date: 2026-02-24
Status: Accepted
Owners: Architecture Owner, Messaging Owner

## Context

Events are currently typed but missing standardized envelope metadata and compatibility governance. This creates hidden breakage risk between producer and consumer teams.

## Decision

All cross-service events must include envelope metadata:

- event_id
- event_type
- event_version
- occurred_at
- producer
- correlation_id
- causation_id

Contract policy:

- Backward compatibility is default.
- Breaking changes require version bump and dual-read rollout.
- Contract tests are mandatory for producer and consumer.

## Consequences

### Positive

- Safe independent deployments.
- Better traceability across async flows.
- Faster incident root-cause analysis.

### Negative / Trade-offs

- More boilerplate in event definitions.
- Additional CI contract test maintenance.

## Alternatives Considered

1. Topic naming version only without payload version field.
2. Unversioned JSON with best-effort compatibility.
3. Migrate to schema registry immediately.

## Rollout Plan

- Introduce envelope type in shared package.
- Migrate one event stream at a time.
- Add compatibility tests before each migration.

## Validation

- Every published event contains required envelope fields.
- Contract tests pass in CI for all changed streams.
