# Review and close checklist

## Spec

- [ ] The issue/plan states what "done" means, in testable terms.
- [ ] Non-goals are explicit; scope did not silently grow.
- [ ] If a decision changed, an ADR exists and supersedes the old one.

## Code

- [ ] The change is the smallest vertical slice; no unrelated refactors.
- [ ] Error paths distinguish "must not retry" from "may retry".
- [ ] State has one writer; no cross-module direct writes.
- [ ] Concurrency/ordering assumptions are stated and tested.
- [ ] Migration/config/protocol changes are backward compatible or have a plan.

## Tests

- [ ] New behavior has a test that fails without the change.
- [ ] Existing tests pass; integration tests are not silently skipped.
- [ ] The test asserts user-visible behavior, not implementation details.
- [ ] Failure injection covers the risky path (if applicable).

## Docs

- [ ] `reference` reflects the new behavior, not the plan's aspiration.
- [ ] `kind`/protocol/config/metric tables updated.
- [ ] Old paths are stubs; historical originals are in `archive/`.
- [ ] `related` links are correct; no duplicated ownership of a fact.
- [ ] `docs-check` green.

## Ops / rollback

- [ ] New metrics/alerts or logs are named and documented.
- [ ] Config defaults are safe; missing required values fail fast.
- [ ] Rollback path is stated (config toggle, deploy previous, data repair).
- [ ] e2e/nightly coverage is identified; not every change needs e2e.

## Close

- [ ] Issue acceptance items are checked or explicitly waived.
- [ ] Close resolution: root cause / change / verification / impact.
- [ ] Durable conclusions written back to `reference`/ADR.
- [ ] Plan archived if complete; issue index/board regenerated.
- [ ] Commit message has what/why + `Closes: issue-NNNN`.
