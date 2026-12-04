---
id: start-developer
title: 接手 / 改代码
type: start
status: active
area: docs
owners: shen
updated: 2026-12-04
review_after: 2027-06-04
related: architecture, message-lifecycle, glossary
---

# 接手 / 改代码

> 目标:30 分钟知道系统怎么跑、改哪里、哪些规则不能碰。
> 先读三篇:[架构](../overview/architecture.md) →
> [一条消息的一生](../overview/message-lifecycle.md) →
> [术语](../overview/glossary.md)。

## 按任务找文档

| 我要做什么 | 先读 |
|---|---|
| 改网关协议 / 命令 / 错误码 | [协议](../reference/gateway/protocol.md)、[命令](../reference/gateway/commands.md)、[错误码](../reference/gateway/errors.md) |
| 改发送校验 / 写 raw | [网关协议](../reference/gateway/protocol.md)、[定序不变量](../reference/sequencer/invariants.md) |
| 改 sequencer | [定序不变量](../reference/sequencer/invariants.md)、[定序运维](../reference/sequencer/operations.md) |
| 改落库 / 历史 / 归档 | [存储 schema](../reference/storage/schema.md)、[分区](../reference/storage/partitioning.md)、[冷归档](../reference/storage/archive.md) |
| 改推送 / 收件人 / 离线触达 | [推送](../reference/messaging/pushing.md)、[离线触达](../reference/messaging/offline-push.md) |
| 改会话 / 撤回 / 已读 / 卡片 | [业务语义](../reference/messaging/business.md)、[kind 注册表](../reference/messaging/kinds.md) |
| 改可观测性 / 告警 | [观测](../reference/runtime/observability.md)、[告警手册](../runbooks/alerts.md) |
| 改 SDK | [SDK 总览](../reference/sdk/overview.md)、[控制协议](../reference/sdk/protocol.md)、[本地库](../reference/sdk/local-store.md) |
| 改消息类型 / 协议字段 | [kind 注册表](../reference/messaging/kinds.md)、[proto](../reference/proto.md) |

## 改代码前必须知道的规则

1. **校验在写 raw 之前。** 一旦分配 seq 再拒绝,会话流里会留下客户端永远等不到的序号。
2. **一个状态只有一个写入方。** 会话状态归 `conv.Store`,seq 归 `pgstore`;别处只读。
3. **三个消费者是三个组。** sequencer / store / pusher 共用一个组会互相抢分区,而且不报错。
4. **store 用 AtStart,pusher 用 AtEnd。** 互换会让 pusher 重启时重推整段历史。
5. **推送可能早于落库。** 补缺口不能“拉一次就断定没漏”,要再确认。
6. **帧预算截断方向跟翻页方向走。** BACKWARD 保留最新,FORWARD 保留最旧;改这里必须跑 e2e。
7. **presence 是旁路索引,不是门禁。** Redis 抖动应降级,不能拒绝认证。
8. **事件占 seq。** `conv_event` / `revoke` / `card_update` 都是流内记录;`read` 只走 Push。

## 开发流程(本地 Issues)

跨模块、有验收、需要追踪的改动先建 issue;一行修复可以直接改。

```bash
# 1. 建 issue(自动分配 4 位编号,生成 docs/issues/0001-*.md)
make issue-new TITLE="网关 TIMEOUT/RETRY 语义回归" KIND=bug PRIORITY=P1 \
  AREA=gateway SLUG=fix-gateway-retry

# 2. 切分支:issue-0001-fix-gateway-retry
git switch -c issue-0001-fix-gateway-retry

# 3. 实现 + 测试;文档/issue/工具快速守门(不依赖 gwx)
make check
make test        # 产品代码测试(需要 ../gwx)

# 4. commit 末尾写 Refs: issue-0001
git commit -m "fix(gateway): 区分 TIMEOUT 与 RETRY

Refs: issue-0001"

# 5. 关闭:写结论、状态改 done、索引/看板重生成
make issue-close ID=1 RESOLUTION="根因 + 修复 + 验证"
```

规则:

- `make issue-list` 看当前队列;`make issues` 重生成索引/看板;
- `done`/`wontfix` 必须有非空「关闭结论」;
- 长期结论回写 `reference/`,issue 只保留执行上下文;
- 大功能先建 `plans/`,issue 是 plan 下的执行切片。

## 工作区

```bash
make gen          # proto + sqlc
make test         # go test -race ./...
make ci           # 提交前完整检查(与 CI 同一份脚本)
go run ./tools/docsgen -check   # 文档 frontmatter/链接/索引
```

单独 clone 时 `github.com/plsenp/gwx` 由 `replace` 指向 `../gwx`,需要把 gwx
放到兄弟目录;CI 会检出它。

## 文档怎么改

- 改代码影响事实时,在同一个 PR 更新对应 reference;
- 新条目按 [`docs/README.md`](../README.md) 的模板,跑 `go run ./tools/docsgen`;
- 历史/一次性内容放 `archive/`,不要塞进 reference。
