# Templates

## Reference

```md
---
id: <area>-<topic>
title: <中文标题>
type: reference
status: active
area: <area>
owners: <owner>
updated: YYYY-MM-DD
review_after: YYYY-MM-DD
related: <id>, <id>
---

# <标题>

> TL;DR:三行以内说清结论。
> 适用:<版本/范围> ｜ 负责人:<owner> ｜ 最后核对:YYYY-MM-DD

## 结论

## 细节与证据

## 怎么验证

## 相关
```

## ADR

```md
---
id: adr-NNNN-<slug>
title: ADR NNNN: <决定>
type: adr
status: active
area: <area>
owners: <owner>
updated: YYYY-MM-DD
related: <id>
---

# ADR NNNN: <决定>

> TL;DR:一句话说清决定与理由。
> 状态:已采纳 / 已被 ADR-NNNN 取代 ｜ 负责人:<owner> ｜ 核对:YYYY-MM-DD

## Context

## Decision

## Consequences

## Alternatives
```

## Plan

```md
---
id: plan-<slug>
title: 计划: <目标>
type: plan
status: draft
area: <area>
owners: <owner>
updated: YYYY-MM-DD
related: <id>
---

# 计划: <目标>

> TL;DR:做什么、为什么现在做。
> 状态:<draft/进行中/已完成> ｜ 负责人:<owner> ｜ 核对:YYYY-MM-DD

## 目标

## 非目标

## 当前状态

## 验收标准
- [ ] ...

## 关闭条件
- 验收全部有自动化用例或明确 e2e;
- 长期结论已回写 reference/ADR;
- 本文归档。
```

## Runbook

```md
---
id: runbook-<topic>
title: <场景>手册
type: runbook
status: active
area: ops
owners: <owner>
updated: YYYY-MM-DD
related: <id>
---

# <场景>手册

> TL;DR:什么时候用、第一步做什么。
> 适用:<环境> ｜ 负责人:<owner> ｜ 核对:YYYY-MM-DD

## 触发条件

## 步骤

## 验证恢复

## 升级/求助
```

## Start page

```md
---
id: start-<role>
title: <角色>
type: start
status: active
area: docs
owners: <owner>
updated: YYYY-MM-DD
related: <id>
---

# <角色>

> 目标:30 秒知道先读哪几篇。
> 先读:<entry> → <entry>。

## 按任务找文档
| 我要做什么 | 先读 |
|---|---|
| ... | ... |
```
