# Audit: docs vs code

## Goal

Find claims in docs that no longer match the code, and either fix them or mark
them historical. Do not rewrite everything; make the current truth findable.

## Steps

1. **Inventory**: list entries by `type/status/area`. Ignore `archive/` unless
   asked.
2. **Extract claims** from each entry: file paths, commands, config keys,
   defaults, ports, table/column names, metric names, protocol numbers,
   dependency behavior, status of features.
3. **Verify against code** with `grep`/`read`: cite `file:line`. Do not trust
   another doc as evidence.
4. **Classify**:
   - P1: would mislead deployment/security/protocol/integration;
   - P2: feature status/behavior outdated;
   - P3: counts/wording.
5. **Fix** the owning entry; if a fact is duplicated, keep one owner and link.
6. **Archive** one-off reports/snapshots; add a 3-line migration stub if a path
   moved.
7. **Regenerate** index and run `docsgen -check`.

## Common drift patterns

- "未实施/暂缓/先不做" but code already has it (check `git log` and symbols).
- "已实现" but code has no path or behavior differs.
- default values/ports/commands copied from an old config example.
- table/column/metric names renamed.
- protocol numbering or error codes changed.
- historical snapshot still written in present tense; freeze it instead.
- two docs disagree; code decides, then update both or link one.

## Output format

For each finding:

```
[P1/P2/P3] path:line
claim: ...
actual: ... (file:line)
fix: ...
```

Keep the list short and evidence-based. After fixing, report:
- files changed;
- checks run (`docsgen -check`, links);
- remaining historical/known gaps.
