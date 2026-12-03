---
id: start-integrator
title: 外部接入(OA / SDK)
type: start
status: active
area: docs
owners: shen
updated: 2026-12-04
review_after: 2027-06-01
related: gateway-protocol, gateway-commands, gateway-errors, sdk-overview, messaging-offline-push
---

# 外部接入(OA / SDK)

> 目标:知道连什么、发什么、收到什么、错了怎么办。
> 先读:[网关协议](../reference/gateway/protocol.md) →
> [命令](../reference/gateway/commands.md) → [错误码](../reference/gateway/errors.md)。

## 三条接入路径

| 路径 | 适合谁 | 入口 |
|---|---|---|
| 长连接客户端 | App / Flutter / Web(规划) | [网关协议](../reference/gateway/protocol.md)、[SDK 总览](../reference/sdk/overview.md) |
| 服务端调用 | OA / 内部服务 / bot | [SDK 总览](../reference/sdk/overview.md)、[业务语义](../reference/messaging/business.md) |
| 离线通知 | 推送网关 | [离线触达契约](../reference/messaging/offline-push.md) |

## 协议速查

- 外层帧:4B 总长 + 1B ver + 1B cmd + 4B seq + 1B extLen + ext + protobuf payload;
- `seq` 是连接内请求关联号,不是消息 seq;消息身份是 `cmid`;
- 业务拒绝走 `Error.code`,传输故障走关闭连接;两类重试语义不同;
- 客户端必须忽略不认识的 `Cmd` 与未知 `Content` 分支。

## 先看这几条

- [命令表与 payload](../reference/gateway/commands.md)
- [错误码与重试语义](../reference/gateway/errors.md)
- [kind 注册表](../reference/messaging/kinds.md):收到的 `Push.kind` 怎么解释
- [撤回 / 已读 / 卡片](../reference/messaging/business.md)
- [SDK 控制协议](../reference/sdk/protocol.md)(只在用 SDK 时看)
- [OA 阶段二](../plans/2026-12-oa-phase2.md)(未实施部分)

## 鉴权

- 客户端:token 经 `CMD_AUTH`,uid 由网关从连接上取,不接受客户端自报;
- 服务端:gRPC + caller 令牌 + 方法白名单,默认拒绝;
- 管理面:`sdk/go/adminclient`,独立端口 + `x-admin-token`,fail-closed。
