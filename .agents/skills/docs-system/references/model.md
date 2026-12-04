# Model: types, status, boundaries

## Choose a type

Ask: **what question does this entry answer?**

| If the reader asks | Type |
|---|---|
| 这个系统是什么?一条消息怎么走? | `overview` |
| 现在这个模块/协议/表的准确行为是什么? | `reference` |
| 为什么选这个方案?否决了什么? | `adr` |
| 还没做什么?怎么算做完? | `plan` |
| 出事时第一步做什么? | `runbook` |
| 我是某类读者,先读哪几篇? | `start` |
| 当时发生了什么? | `archive` |

Decision rules:

- If it changes with code every week → `reference`.
- If it is a choice with alternatives and consequences → `adr`.
- If it has an open/closed condition → `plan` (and issues for execution).
- If it is a sequence of commands under pressure → `runbook`.
- If it is a one-off report → `archive` from day one.

## Status

| status | meaning | may be edited? |
|---|---|---|
| `draft` | proposal, not authoritative | yes |
| `active` | current truth | yes, with `updated` |
| `deprecated` | replaced; keep a pointer | only the pointer |
| `archived` | historical | no (errata only) |

`plan` uses `draft` while proposed, `active` while in progress; when done,
move the durable conclusions to `reference`/`adr` and archive the plan.
`adr` is `active` once accepted; use `Superseded by <id>` plus `deprecated`.

## Boundaries

- **Reference vs plan**: reference says "is"; plan says "will be". Never let a
  plan's future tense leak into reference.
- **ADR vs reference**: ADR explains why; reference explains what. Link both.
- **Issue vs reference**: issue is this change's context and acceptance;
  reference is the durable result.
- **Archive vs deprecated**: archive is a historical snapshot; deprecated is a
  still-published entry replaced by another. Link the replacement.

## One fact, one place

If two entries need the same table/default/command, pick one as owner and link
the other. Duplication is how drift starts.

## Review dates

`review_after` is a reminder, not a correctness guarantee. Set it to the next
likely change (migration, protocol version, dependency upgrade), not a random
six months.
