---
id: messaging-offline-push
title: 离线触达契约
type: reference
status: active
area: pusher, offline
owners: shen
updated: 2026-12-04
related: messaging-pushing, runtime-observability
---

# 离线触达契约

> TL;DR:linkx 不接厂商推送 SDK。pusher 发现收件人离线时,向 NATS subject
> `linkx.push.offline` 发布 `OfflineEvent`;推送网关消费后决定是否走 APNs / FCM /
> 厂商通道。事件是提醒,不是投递通道,丢了不补。

> 适用:实现或运维推送网关、改离线提醒策略 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 离线触达是 **linkx 与推送网关之间的契约**,推送网关不在本仓库内。
- 事件按收件人逐条发布;在线的人走原 Push 链路,离线的人发事件,两者不互斥。
- **只对 `kind=""` 的用户消息发**。会话事件、撤回、已读、卡片更新都不产生通知。
- 发布是 **fire-and-forget**:NATS 不是 JetStream,发布失败只记日志,不重试。
- **presence 查询失败不算离线**:整批按失败重试,只有 presence 成功返回且 uid 不在
  任何网关结果里,才发离线事件。
- 消息本身在会话流里,客户端上线后拉得到;离线提醒只负责「叫他来看」。

## 细节与证据

### 链路

```
客户端发消息
  → ingress / Kafka
  → pusher 算收件人 + 查 presence
      ├─ 在线:推给网关(Push RPC),原有链路
      └─ 离线:发布 OfflineEvent 到 NATS(subject=linkx.push.offline)
                → 推送网关消费 → APNs / FCM / 厂商通道
```

pusher 的收件人解析与在线路由见[下行推送](pushing.md);本文只定义离线这一段。

### OfflineEvent

`linkx.offline.v1.OfflineEvent`(见 `proto/linkx/offline/v1/offline.proto`):

| 字段 | 说明 |
|---|---|
| `uid` | 收件人(离线的那个人),事件按人发 |
| `conv` | 会话 id。推送网关按它合并 |
| `seq` | 消息在会话里的序号,越大越新 |
| `kind` | 消息类型;linkx 只对用户消息发(空串),所以恒为空 |
| `preview` | 会话列表摘要,**不含正文全文**(文本 40 字/类型占位) |
| `count` | linkx 恒为 1。合并窗口累计条数由推送网关维护 |
| `ts` | 消息时间(Unix 毫秒) |
| `mention` | 这条消息是否 @ 了收件人。推送网关据此绕过免打扰 |
| `sender` | 发送者 uid,供显示「谁发的」 |

`preview` 由 pusher 从 `Content` 生成:文本截断,非文本给类型占位。推送网关可以按自己
的隐私策略替换展示文案,但不能假设 `preview` 是完整正文。

### 语义与边界

- **fire-and-forget**:NATS 不是 JetStream,事件丢了不补。消息本身在会话流里,客户端
  上线后拉得到;推送只是提醒,不是投递通道。
- **只对 `kind=""` 的用户消息发**:`conv_event`(退群/入群)、`revoke`(撤回)、
  `read`(已读回执)、`card_update`(卡片状态)都不产生通知。撤回更不该把
  「你有一条消息」推给用户。
- **部分离线也触发**:群聊里在线的人走原链路,离线的人发事件 —— 两者不互斥。
- **presence 查询失败时不算离线**:`routes()` 返回错误时整批按失败重试(受 pusher
  `retry_budget` 约束,默认 2m),不会把「不知道是否在线」当成离线。只有 presence
  成功返回、但 uid 不在任何网关结果里,才发离线事件。代价是 Redis 持续不可用时离线
  提醒会延迟;消息仍在会话流里。
- **批内合并**:同一批(同会话连续到达)只发最新一条用户消息的事件,避免 100 条消息
  刷 100 个事件。跨批/跨会话的合并是推送网关的职责。
- **不重试**:发布失败只记日志。`linkx_pusher_offline_events_total` 统计**尝试**发送
  的事件数,不是成功数。
- **每个收件人单独一条**:`mention` 是「这条消息 @ 了我」,对不同的人结论不同,不能
  按消息广播同一条事件。

### 推送网关的责任

- 厂商 token 的注册、失效与重绑;
- 合并窗口与去重(用 `conv` + `seq` 判新旧);
- 静默时段、免打扰(除 `mention=true`);
- 多端/多设备的去重(同一 `uid` 可能收到多条,按 `conv` 合并);
- 展示文案:用 `preview` 或按自己的隐私策略替换;
- 根据 `count`/窗口决定通知标题里的「N 条新消息」,linkx 不累计。

### 部署与配置

pusher(core 内嵌或独立进程)需要 `nats_url`;回执订阅也用这条连接。未配置 NATS 时
pusher 起不来 —— 这是既有约束,离线触达复用它,没有新增必填配置。没有接推送网关的
部署可以不消费该 subject,不影响消息投递。

### 指标与排查

| 指标 | 含义 |
|---|---|
| `linkx_pusher_offline_events_total` | 尝试发布的离线事件数(按收件人计,不是成功数) |
| `linkx_pusher_offline_total` | 推送阶段收件人不在线的人次(与事件数口径不同) |
| `linkx_pusher_no_route_total` | 收件人没有可用网关的消息数 |

**推送网关收不到事件**时依次查:pusher 是否配置了 `nats_url`、subject 是否为
`linkx.push.offline`、NATS 是否连通、事件是否只对 `kind=""` 产生。Redis 不可用期间
事件会延迟而不是丢失语义 —— 消息仍在 `conv_msg`。

## 怎么验证

- `go test ./internal/pusher`:离线事件字段、`mention`、批内只发最新一条、presence
  失败不产生事件。
- `e2e -offline`:收件人离线时事件出现在 NATS(需先 `reset.sh`)。
- 线上看 `linkx_pusher_offline_events_total` 与推送网关的消费计数,两者偏差过大时
  先查 NATS 连接与 subject。

## 相关

- [下行推送](pushing.md)
- [运行时可观测性](../runtime/observability.md)
- [一条消息的一生](../../overview/message-lifecycle.md)
