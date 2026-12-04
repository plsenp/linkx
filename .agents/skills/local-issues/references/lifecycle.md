# Issue lifecycle

## States

| state | meaning | who moves it |
|---|---|---|
| `open` | accepted, not started | creator/owner |
| `in-progress` | actively being changed | owner |
| `blocked` | cannot proceed; `blocked_by` required | owner |
| `done` | acceptance met; `closed` + resolution required | owner/reviewer |
| `wontfix` | deliberately not doing; `closed` + reason required | owner |

## Transitions

```
open → in-progress → done
  │         │
  ├────────→ blocked → in-progress
  └────────→ wontfix
```

- `open → done` is allowed for a small change; still write the resolution.
- `blocked` must name the external dependency in `blocked_by`; otherwise use
  `open` with a note.
- Reopening is allowed: set `status: open`, clear `closed` (or keep and append
  a note in the body). The index sorts by status, not history.
- Do not delete closed issues; they are the execution record.

## Acceptance

An issue is done when:

1. Every checklist item is checked, or explicitly waived with a reason;
2. The project's tests (unit/CI/e2e as relevant) pass;
3. The close resolution says: root cause / what changed / how verified;
4. Durable facts are written back to `reference/` or an ADR.

## Close resolution

Short, evidence-based:

```
根因: ...
修复: ...
验证: go test ./...; e2e -s1; 手工 ...
影响/回滚: ...
```

Do not write a commit-by-commit diary. Git has that.

## Priority

| priority | meaning |
|---|---|
| P0 | production outage/security/data loss |
| P1 | blocks release or a major path |
| P2 | normal improvement |
| P3 | nice-to-have/docs |

Priority is about order, not effort.

## Relation to plan/ADR/reference

- A **plan** can produce several issues; the plan owns the goal, issues own the
  slices.
- An **ADR** records a decision; issues implement it.
- A **reference** records the resulting behavior; link it from the close
  resolution.
