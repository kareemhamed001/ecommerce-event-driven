# Engineering Standards (Phase 0)

## Branching and Delivery

- Main branch is always releasable.
- Use short-lived feature branches.
- Merge only via pull request with required checks green.
- Use squash merge with conventional commit title.

## Pull Request Requirements

- Architecture impact section is mandatory.
- Test evidence section is mandatory.
- Contract impact section is mandatory for event changes.
- At least one reviewer from service owner group.

## Code Standards

- Keep adapters thin; business logic belongs in application/domain.
- No direct infrastructure imports in domain packages.
- Avoid map[string]any for cross-service payloads.
- Prefer typed errors and centralized transport error mapping.

## Testing Strategy

- Unit tests: domain and application logic.
- Integration tests: persistence and messaging adapters.
- Contract tests: producer/consumer compatibility.
- Replay/idempotency tests for side-effect consumers.

## Security and Configuration

- Do not commit secrets.
- Validate all external inputs at boundaries.
- Keep environment defaults non-production only.
- Use migration scripts for all schema changes.

## Documentation Policy

- Every architecture decision uses ADR format.
- Service README includes runbook links and key dashboards.
- Any event contract change updates contract docs and tests in same PR.
