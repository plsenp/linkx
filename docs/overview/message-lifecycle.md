---
id: message-lifecycle
title: 一条消息的一生
type: overview
status: active
area: platform
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: architecture, gateway-protocol, sequencer-invariants, messaging-pushing
---

# 一条消息的一生

> TL;DR:客户端 `CMD_SEND` → 网关填 uid → ingress 校验 → 写 raw → sequencer
> 分配 seq → store 落库 / pusher 推送并行。客户端拿到 ack 只代表“定了序”。

```
① 客户端 CMD_SEND
     │  帧头 seq = 客户端自己递增的请求号,与消息 seq 无关
     ▼
② gateway.handleSend
     │  认证态检查 / payload 上限 / 解析 SendRequest / 填 uid
     ▼
③ ingressclient → gRPC IngressService.Send
     ▼
④ ingress.Send(校验)→ ingress.Ingress.Send(投递)
     │  a. 参数校验
     │  b. Rules.Check:封禁 → 单聊参与方 → 群存在 → 在群 → 未禁言
     │  c. 注册 NATS 回复等待
     │  d. ProduceSync 写 raw(key = conv_id;headers: sender/cmid/reply)
     │  e. 同步等 NATS 回 seq(ReplyTimeout 默认 5s)
     │  f. 回 SendResponse{seq};业务拒绝走 error,传输故障走 gRPC status
     ▼
⑤ sequencer(每分区一个 worker,分区内串行)
     │  按 (conv, sender, cmid) 去重 → 分配会话内 seq → 写 kafka-seq
     ▼
⑥ 分叉:两个独立消费者并行读同一个 kafka-seq
     ├─ store(AtStart)→ conv_msg,ON CONFLICT DO NOTHING
     └─ pusher(AtEnd)→ 收件人 → presence → 按网关分组 → Push
     ▼
⑦ gateway.Registry.Sessions(uid, device)→ 一次 Broadcast
     ▼
⑧ 客户端 CMD_PUSH,按 (conv, seq) 去重排序
```

## 三条旁路

| 旁路 | 入口 | 路径 |
|---|---|---|
| 状态变更 | `ConvService.*` | 一个 PG 事务(改状态 + 写 outbox)→ 提交后同步推 raw → 失败留 relay |
| 拉历史 | `CMD_HISTORY` | gateway 填 uid → HistoryService.List → 成员校验 → store.LoadRange → 帧预算截断 |
| 在线状态 | gwx 钩子 | `OnAuthed` → HSET + HEXPIRE;`OnClose` → HDEL;后台续期 |

## 三个容易误解的点

1. **ack 只代表定了序。** 落库和推送是第 ⑥ 步的两个独立消费者,可能都还没发生。
   客户端收到推送时,消息不一定已经在 `conv_msg` 里;补缺口要再确认一次。
2. **推送是尽力而为。** 推送失败不回滚、不重试到成功;消息仍在 `conv_msg`,
   客户端重连按 seq 拉历史。
3. **事件也占 seq。** `conv_event` / `revoke` / `card_update` 与会话消息在同一条
   时间线上;`read` 只在 Push 里,不占 seq、不落库。

## 失败语义

| 情况 | 客户端看到 | 处置 |
|---|---|---|
| 校验拒绝 | `Error.code` 100–108 | 不重试,按错误码提示 |
| 确定未写(校验组件故障/NATS 断) | `RETRY` | 连接保持,退避后原样重发 |
| 可能已写(等 seq 超时) | `TIMEOUT` + 断连 | 重连后用**同 cmid**重发,靠去重拿回原 seq |
| 推送失败 | 无 | 客户端重连补拉;推送不保证送达 |

## 相关

- [网关协议与命令](../reference/gateway/commands.md)
- [定序不变量](../reference/sequencer/invariants.md)
- [推送](../reference/messaging/pushing.md)
- [kind 注册表](../reference/messaging/kinds.md)
