---
name: dev-pipeline
description: >
  Orchestrate a change end-to-end: classify it, write or update the plan/ADR,
  create a local issue, implement with tests, run docs/issue/code checks,
  review, close the issue, and write durable conclusions back to reference.
  Use when starting a feature, migration, or multi-step change, or when the
  user asks how to run the development workflow.
license: MIT
compatibility: >
  Best with the docs-system and local-issues skills installed. Commands are
  examples; adapt to the project's Makefile/Mage/task runner.
metadata:
  version: "0.1.0"
---

# Dev Pipeline

## When to use

- 开始一个功能/迁移/跨模块修复;
- 用户问"下一步做什么/怎么保证文档和代码一起更新";
- 需要把 plan、issue、代码、测试、文档收尾串成一条可追踪的线。

不要用它替代:需求取舍、生产发布审批、事故指挥、纯代码评审。

## Classify first

| 改动 | 入口 |
|---|---|
| 一行修复、无验收、无跨模块 | 直接改 + 测试 + commit |
| 有明确验收、跨文件/模块 | 建一个 issue(`local-issues`) |
| 有架构取舍/新契约 | 先 ADR(`docs-system`) |
| 多阶段/产品级 | 先 plan,再拆 issues |

If unsure, start with an issue; if the issue grows an architectural decision,
add an ADR; if it spans releases, add a plan.

## Pipeline

```
classify
  ├─ plan (docs/plans)         goal / non-goals / acceptance / close condition
  ├─ ADR (docs/adr)            context / decision / consequences / alternatives
  └─ issue (docs/issues)       this slice / acceptance / close resolution
        ↓
branch issue-NNNN-<slug>
        ↓
implement + tests
        ↓
local gate: make check       docs + issues + tools (or project equivalent)
        ↓
full gate: make ci           build/vet/race/generation/SDK
        ↓
review checklist
        ↓
close issue + write back reference + archive plan + regenerate index
```

## Steps

1. **Read before writing**: the relevant `reference/` entry and ADR. If they
   don't exist, that's the first gap to fill.
2. **Write the plan/ADR only if the decision is not obvious.** A plan without
   acceptance and a close condition is a wish.
3. **Create the issue** with 1–3 acceptance checks. Link `plan`/`related`.
4. **Branch**: `issue-NNNN-<slug>`; commit trailers `Refs: issue-NNNN`.
5. **Implement the smallest vertical slice**; keep tests next to the change.
6. **Run local gates**, fix red before review. Do not hand over "mostly green".
7. **Review**: use the checklist in `references/checklist.md`; verify claims
   against code, not memory.
8. **Close**: `issue close -id N -resolution "root cause / fix / verification"`.
9. **Write back**: update `reference`/ADR; archive completed plans; regenerate
   `docs/INDEX.md` and issue board.
10. **Report**: what changed, what is proven, what remains, rollback.

## Gates

| gate | command (example) | blocks |
|---|---|---|
| docs | `make docs-check` | broken frontmatter/links/index |
| issues | `make issue-check` | invalid state/index/close resolution |
| local | `make check` | docs/issues/tools |
| full | `make ci` | build/vet/race/generation/SDK |
| e2e | nightly / pre-release | protocol/timing/config |

Never claim a gate passed unless you ran it and saw the output.

## Boundaries

- Human decides: scope, architecture tradeoffs, release, incident command.
- Agent may: draft plan/ADR/issue, implement, run checks, propose close.
- Do not auto-merge or auto-deploy unless the user explicitly asks.
- If a check fails for environment reasons (missing dependency), say so and
  distinguish environment failure from code failure.

## Closeout checklist

- [ ] Issue acceptance met and checked;
- [ ] `reference` updated (or explicitly "no behavior change");
- [ ] ADR added/superseded if a decision changed;
- [ ] Plan archived if complete;
- [ ] `docs/INDEX.md` and issue board regenerated;
- [ ] `docs-check` + `issue-check` green;
- [ ] Commit message says what/why and references the issue;
- [ ] Report includes verification evidence and remaining risks.

## References

- `references/checklist.md` — review/close checklist with prompts.
- `docs-system` skill — entry types, templates, audit.
- `local-issues` skill — issue states, commands, close rules.
