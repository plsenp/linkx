<!-- 由 tools/docsgen 生成,不要手改;运行 go run ./tools/docsgen 更新 -->

# 文档索引

> 先按角色进入,再用下面的表过滤。文档规范见 [README](README.md)。

## 按角色

- [接手 / 改代码](start/developer.md)
- [运维 / 排障](start/operator.md)
- [外部接入](start/integrator.md)
- [产品 / 管理](start/product.md)
- [执行队列](issues/INDEX.md)

## 总览

| ID | 标题 | 状态 | 领域 | 负责人 | 更新 |
|---|---|---|---|---|---|
| [`architecture`](overview/architecture.md) | 系统架构 | active | platform | shen | 2026-12-04 |
| [`glossary`](overview/glossary.md) | 术语表 | active | platform | shen | 2026-12-04 |
| [`message-lifecycle`](overview/message-lifecycle.md) | 一条消息的一生 | active | platform | shen | 2026-12-04 |

## 当前实现

| ID | 标题 | 状态 | 领域 | 负责人 | 更新 |
|---|---|---|---|---|---|
| [`code-style`](reference/code-style.md) | 代码规范 | active | platform | shen | 2026-12-04 |
| [`gateway-commands`](reference/gateway/commands.md) | 网关命令与 payload | active | gateway | shen | 2026-12-04 |
| [`gateway-errors`](reference/gateway/errors.md) | 网关错误码与重试语义 | active | gateway | shen | 2026-12-04 |
| [`gateway-protocol`](reference/gateway/protocol.md) | 网关接入协议 | active | gateway | shen | 2026-12-04 |
| [`media`](reference/media.md) | 媒体服务 | active | media | shen | 2026-12-04 |
| [`messaging-business`](reference/messaging/business.md) | 业务语义与撤回/已读 | active | messaging, ingress, conv | shen | 2026-12-04 |
| [`messaging-kinds`](reference/messaging/kinds.md) | kind 注册表 | active | messaging | shen | 2026-12-04 |
| [`messaging-offline-push`](reference/messaging/offline-push.md) | 离线触达契约 | active | pusher, offline | shen | 2026-12-04 |
| [`messaging-pushing`](reference/messaging/pushing.md) | 下行推送 | active | pusher | shen | 2026-12-04 |
| [`proto`](reference/proto.md) | 协议定义与生成 | active | proto | shen | 2026-12-04 |
| [`runtime-bench-method`](reference/runtime/bench-method.md) | 压测方法与基线 | active | performance, ops | shen | 2026-12-04 |
| [`runtime-deployment`](reference/runtime/deployment.md) | 部署形态与端口 | active | platform, ops | shen | 2026-12-04 |
| [`runtime-observability`](reference/runtime/observability.md) | 可观测性 | active | observability, platform | shen | 2026-12-04 |
| [`sdk-local-store`](reference/sdk/local-store.md) | SDK 本地消息库 | active | sdk, storage | shen | 2026-12-04 |
| [`sdk-overview`](reference/sdk/overview.md) | SDK 总览 | active | sdk | shen | 2026-12-04 |
| [`sdk-protocol`](reference/sdk/protocol.md) | SDK 控制协议 | active | sdk | shen | 2026-12-04 |
| [`sequencer-invariants`](reference/sequencer/invariants.md) | 定序不变量 | active | sequencer | shen | 2026-12-04 |
| [`sequencer-operations`](reference/sequencer/operations.md) | 定序运维与恢复 | active | sequencer, ops | shen | 2026-12-04 |
| [`storage-archive`](reference/storage/archive.md) | 冷归档与导出 | active | archive | shen | 2026-12-04 |
| [`storage-partitioning`](reference/storage/partitioning.md) | conv_msg 分区 | active | store, archive | shen | 2026-12-04 |
| [`storage-schema`](reference/storage/schema.md) | 存储 schema | active | store, conv, read | shen | 2026-12-04 |

## 运维手册

| ID | 标题 | 状态 | 领域 | 负责人 | 更新 |
|---|---|---|---|---|---|
| [`runbook-alerts`](runbooks/alerts.md) | 告警手册 | active | ops | shen | 2026-12-04 |
| [`runbook-deploy`](runbooks/deploy.md) | 部署手册 | active | ops | shen | 2026-12-04 |
| [`runbook-e2e`](runbooks/e2e.md) | 端到端验证 | active | ops, testing | shen | 2026-12-04 |
| [`runbook-incident`](runbooks/incident.md) | 排障手册 | active | ops | shen | 2026-12-04 |
| [`runbook-sequencer`](runbooks/sequencer.md) | 定序器运维手册 | active | sequencer, ops | shen | 2026-12-04 |

## 决策记录

| ID | 标题 | 状态 | 领域 | 负责人 | 更新 |
|---|---|---|---|---|---|
| [`adr-0001-rewrite-sequencer`](adr/0001-rewrite-sequencer.md) | ADR 0001: 重写定序器 | active | sequencer | shen | 2026-12-04 |
| [`adr-0002-conv-outbox`](adr/0002-conv-outbox.md) | ADR 0002: 会话状态与 outbox | active | conv | shen | 2026-12-04 |
| [`adr-0003-archive-v3`](adr/0003-archive-v3.md) | ADR 0003: 分区与冷归档 v3 | active | store, archive | shen | 2026-12-04 |
| [`adr-0004-push-tier1`](adr/0004-push-tier1.md) | ADR 0004: 大群推送只做档 1 | active | pusher | shen | 2026-12-04 |

## 计划

| ID | 标题 | 状态 | 领域 | 负责人 | 更新 |
|---|---|---|---|---|---|
| [`plan-oa-phase2`](plans/2026-12-oa-phase2.md) | 计划: OA 接入阶段二 | draft | ingress, oa | shen | 2026-12-04 |
| [`plan-web-wasm`](plans/2026-12-web-wasm.md) | 计划: Web/WASM (P5) | draft | sdk, web | shen | 2026-12-04 |

## 历史归档

| ID | 标题 | 状态 | 领域 | 负责人 | 更新 |
|---|---|---|---|---|---|
| [`archive-index`](archive/README.md) | 历史归档 | archived | archive | shen | 2026-12-04 |

## 维护

- `go run ./tools/docsgen` 重新生成本页;
- `go run ./tools/docsgen -check` 在 CI 校验 frontmatter、链接与索引;
- `go run ./tools/docsgen -area sequencer` 只看一个领域。
