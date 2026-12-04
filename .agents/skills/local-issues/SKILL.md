---
name: local-issues
description: >
  Track multi-step work with a repository-local Markdown issue tracker when
  there is no remote or GitHub Issues. One file per issue, a small state
  machine, generated index/board, close resolutions, and branch/commit
  conventions. Use when starting or tracking a feature, bug, migration, or
  multi-step task that needs acceptance criteria.
license: MIT
compatibility: >
  Requires a project root with docs/ (or go.mod). The bundled issue tool is a
  single-file Go program using only the standard library; Go 1.22+ is enough.
metadata:
  version: "0.1.0"
---

# Local Issues

## When to use

- 没有 remote,或不想为流程引入 GitHub/GitLab;
- 一个改动跨多个文件/模块,需要验收标准与关闭记录;
- 想把「计划 → 实现 → 验证 → 关闭 → 回写文档」串起来。

不要为一行修复、纯格式改动、一次性问答建 issue。小改动直接 commit。

## Model

一个 issue 一个 Markdown 文件,状态在 frontmatter;`INDEX.md`/`BOARD.md` 由工具
生成,不手改。

```
docs/issues/
  INDEX.md
  BOARD.md
  0001-fix-gateway-retry.md
```

```yaml
---
id: issue-0001
title: 网关 TIMEOUT/RETRY 语义回归
type: issue
kind: bug                 # bug | feature | task | doc
status: open              # open | in-progress | blocked | done | wontfix
priority: P1              # P0 | P1 | P2 | P3
area: gateway
owners: shen
created: 2026-12-04
updated: 2026-12-04
closed:                   # done/wontfix 必填
blocked_by:               # blocked 必填
plan:                     # 可选,关联 plan id
related: gateway-errors   # 可选
---
```

Body shape: TL;DR / 背景与复现 / 验收标准 / 实现记录 / 决策 / 关闭结论。

## Workflow

```
open → in-progress → done
  │         │
  └→ blocked└→ wontfix
```

1. **Create**: `issue new -title ... -kind ... -priority ... -area ...`.
2. **Branch**: `issue-0001-fix-gateway-retry`.
3. **Implement** with acceptance criteria as the definition of done.
4. **Commit**: `Refs: issue-0001` in the trailer; `Closes: issue-0001` when done.
5. **Check**: `docs-check` + project tests.
6. **Close**: `issue close -id 1 -resolution "root cause + fix + verification"`.
7. **Write back**: durable conclusions go to `reference/` or an ADR; the issue
   stays as execution history.

## Tool

Bundled single-file tool (standard library only):

```bash
go run "$SKILL_DIR/scripts/issue/main.go" new \
  -title "..." -kind bug -priority P1 -area gateway -slug fix-gateway-retry
go run "$SKILL_DIR/scripts/issue/main.go" list
go run "$SKILL_DIR/scripts/issue/main.go" close -id 1 -resolution "..."
go run "$SKILL_DIR/scripts/issue/main.go" board
go run "$SKILL_DIR/scripts/issue/main.go" check
```

If the project has `tools/issue`, prefer `go run ./tools/issue ...` or the
project's `make issue-*` targets. The tool finds the project root by walking up
to `docs/` or `go.mod`.

## Install into a project

1. Copy `scripts/issue/main.go` to `<project>/tools/issue/main.go`;
2. add Make targets (`issue-new`, `issue-list`, `issue-close`, `issues`,
   `issue-check`);
3. add `issue-check` to CI/docs check;
4. add one line to the project's docs index for `docs/issues/INDEX.md`.

The tool creates `docs/issues/INDEX.md` and `BOARD.md`; commit them.

## Rules

- `done`/`wontfix` requires `closed` date and non-empty 关闭结论;
- `blocked` requires `blocked_by`;
- `INDEX.md`/`BOARD.md` are generated; never hand-edit;
- issue is execution context, not durable reference;
- keep only open/blocked items visible; done/wontfix collapse in the index;
- no remote: `git log --grep issue-0001` is the timeline.

## Done checklist

- [ ] Issue has acceptance criteria;
- [ ] Branch/commit reference the id;
- [ ] Tests or e2e prove acceptance;
- [ ] `issue-check` and `docs-check` pass;
- [ ] Close resolution is non-empty and links to updated reference;
- [ ] Index/board regenerated.

## References

- `references/lifecycle.md` — state transitions, blockers, close rules;
- `references/templates.md` — issue body templates by kind.
