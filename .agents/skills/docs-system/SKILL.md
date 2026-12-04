---
name: docs-system
description: >
  Build and maintain an issue-style documentation system: atomic Markdown
  entries with frontmatter, generated index, role entry points, and clear
  reference / ADR / plan / runbook / archive separation. Also audits existing
  docs against code to find drift. Use when creating, reorganizing, auditing,
  or migrating project documentation.
license: MIT
compatibility: >
  Requires a project root with a docs/ directory (or go.mod). The bundled
  docsgen is a single-file Go program using only the standard library; Go 1.22+
  is enough.
metadata:
  version: "0.1.0"
---

# Documentation System

## When to use

- 新项目要建立文档结构,或旧项目文档太长、入口难找、事实与计划混在一起;
- 要审计「文档说的」和「代码做的」是否一致;
- 要新增/重构 ADR、plan、runbook、reference;
- 要把长文档拆成条目并保留旧路径迁移提示。

不要用它做:需求取舍、事故指挥、纯代码评审(那些是别的 skill/流程)。

## Core model

一篇文档只回答一个问题。四类文档,四种生命周期:

| type | 回答什么 | 生命周期 |
|---|---|---|
| `overview` | 系统是什么、一条消息怎么走 | 少改,链接到 reference |
| `reference` | 现在是什么:协议、默认值、表、指标 | 随代码更新 |
| `adr` | 为什么这么选,否决了什么 | 决策时冻结,可被 Superseded |
| `plan` | 还没做什么、验收、关闭条件 | 完成后归档 |
| `runbook` | 出事时照着做什么 | 随部署/告警更新 |
| `start` | 某类读者先读哪几篇 | 只做导航 |
| `archive` | 当时是什么 | 不追代码 |

状态机:`draft → active → deprecated → archived`。
Issue 是执行层,见 `local-issues` skill;不要把 issue 当 reference。

## Layout

```
docs/
  INDEX.md                 # generated, never hand-edit
  README.md                # this system's rules/templates
  start/                   # role entry points
  overview/
  reference/
    <area>/*.md
  runbooks/
  adr/
  plans/
  issues/                  # optional, local-issues skill
  archive/
```

If the project uses different names, keep the same semantics and update the
`indexedDirs` list in `scripts/docsgen/main.go`.

## Frontmatter

```yaml
---
id: sequencer-invariants
title: 定序不变量
type: reference
status: active
area: sequencer
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: sequencer-operations, storage-schema
---
```

Required: `id,title,type,status,area,owners,updated`.
`id` must be globally unique, lowercase letters/digits/hyphens.
`related` references other ids.
`review_after` is the re-check date, not a hard expiry.

## Entry shape

```md
# Title

> TL;DR: 3 lines max.
> 适用:version/scope | 负责人:xxx | 最后核对:YYYY-MM-DD

## 结论

## 细节与证据

## 怎么验证

## 相关
```

Rules:

1. Conclusion first; a reader should decide in 30 seconds whether this is the
   right doc.
2. One entry, one question. Over ~200 lines: split.
3. Facts and process separate. Discussion goes to PR/commit; the doc gets the
   conclusion. Historical originals go to `archive/`.
4. Do not duplicate a fact across entries. Put it in one `reference`, link the
   rest.
5. ADR: `Context / Decision / Consequences / Alternatives`.
6. Plan: goal, non-goals, acceptance, close condition, current status.

## Workflow

### Create a new entry

1. Choose type/directory; copy the shape above.
2. Fill frontmatter; connect `related`.
3. Run the generator (below); commit the index with the entry.
4. If it belongs to a role, add a link in `start/<role>.md`.

### Update an entry

- Change the fact and `updated`;
- If the change affects architecture, add/supersede an ADR;
- If it changes a plan's status, move it to `reference` or `archive` when done;
- Re-run the generator and `-check`.

### Audit drift (docs vs code)

1. Inventory entries by `type/status/area`.
2. For each factual claim, verify against code: paths, commands, config keys,
   defaults, ports, table names, metric names, protocol numbers.
3. Classify:
   - P1: wrong command/config/protocol/security fact;
   - P2: outdated status or missing feature;
   - P3: counts/wording.
4. Fix the entry, or mark it `deprecated` and link the replacement.
5. Record one-off audits as `archive`; do not keep updating them.
6. Re-run `docsgen -check` and a link check.

### Migrate a long doc

1. Copy the original to `docs/archive/<date>-<name>.md` (or archive dir).
2. Split into entries; keep the original's reasoning in ADR/plan.
3. Replace the old path with a 3-line stub pointing to the new entries.
4. Update code/doc references to the new paths.
5. Delete stubs after one release cycle.

## Tool

Bundled single-file generator (standard library only):

```bash
# in the target project root
go run "$SKILL_DIR/scripts/docsgen/main.go"          # write docs/INDEX.md
go run "$SKILL_DIR/scripts/docsgen/main.go" -check   # CI
go run "$SKILL_DIR/scripts/docsgen/main.go" -area sequencer
```

If the project has its own `tools/docsgen`, prefer `go run ./tools/docsgen`.
The script finds the project root by walking up to `docs/` or `go.mod`.

CI: run `-check` in the same job as build/tests. It validates frontmatter,
unique ids, `related` ids, relative links, and that `docs/INDEX.md` is current.

## Done checklist

- [ ] Every changed entry has valid frontmatter and `updated`;
- [ ] `related` ids exist;
- [ ] `docs/INDEX.md` regenerated;
- [ ] `docsgen -check` passes;
- [ ] old paths are stubs if files moved;
- [ ] historical originals are in `archive/`, not mixed into reference;
- [ ] role entry pages still point to the right entries.

## References

- `references/model.md` — type/status decisions and examples;
- `references/templates.md` — copy-paste templates for reference/ADR/plan/runbook;
- `references/audit.md` — drift audit checklist and severity rules.
