# ADR 001: Layered Architecture and Dependency Boundaries

Date: 2026-02-24
Status: Accepted
Owners: Architecture Owner, Service Owners

## Context

The current codebase mixes transport and persistence logic with business logic across multiple services. This increases coupling, reduces testability, and creates risky changes.

## Decision

Adopt a strict layered architecture in every service:

- interfaces -> application -> domain
- infra implements application ports only
- domain is framework-free and does not import transport/db/messaging libraries

Standard structure per service:

- cmd/main.go
- internal/bootstrap
- internal/domain
- internal/application
- internal/interfaces
- internal/infra
- migrations
- tests

## Consequences

### Positive

- Business rules become testable without network/database dependencies.
- Adapter changes do not force domain refactors.
- New contributors get consistent service structure.

### Negative / Trade-offs

- Initial refactor cost is significant.
- Temporary duplication while migrating vertical slices.

## Alternatives Considered

1. Keep current structure and only add tests.
2. Move to a single monolithic architecture.
3. Partial layering by service.

## Rollout Plan

- Apply structure in new code immediately.
- Migrate existing services by vertical slices.
- Enforce import-boundary checks in CI.

## Validation

- No domain package imports infra/framework packages.
- Consumers/handlers call application layer only.
- Architecture review checklist passes in PRs.
