---
id: messaging-business
title: 业务语义与撤回/已读
type: reference
status: active
area: messaging, ingress, conv
owners: shen
updated: 2026-12-04
related: messaging-kinds, adr-0002-conv-outbox, gateway-commands
---

# 业务语义与撤回/已读

> TL;DR:业务按「和定序的关系」分三类:准入型走同步 `Validator` chain,语义型必须
> 内建进骨架,旁路型用独立 Kafka 消费组。撤回是追加一条 `kind="revoke"` 的消息,
> 已读是 `conv_read` 里的一行 —— 两者都不改写原消息。

> 适用:接入审核/统计/机器人/通话/撤回/已读的服务与 SDK ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

| 项 | 决定 |
|---|---|
| 分判据 | **拒绝之后会话流里会不会留痕迹**,不是「算不算业务」 |
| 准入型(发之前) | 同步接口 hook:`ingress.Validator` chain,可拒绝,不留 seq |
| 语义型(定序中) | **只能内建**。`seq` 是客户端重建状态的唯一依据 |
| 旁路型(定序之后) | **Kafka 独立消费组**,不是函数 hook,不影响投递 |
| 撤回 | 追加 `kind="revoke"`,**绝不改写原行**;本人 2 分钟,后台 90 天 |
| 已读 | `conv_read` 一行,**不占 seq、不进归档**,只前进不后退 |
| 编辑 | **不做**,用「撤回 + 重发」替代 |
| bot / 通话记录 | 同一个 `SendAsService`;bot 是普通 uid,通话记录是 `Content.call` |

## 细节与证据

### 三类落位

| 位置 | 时机 | 机制 | 失败语义 |
|---|---|---|---|
| 准入型 | 写 raw 之前 | 同步 `Validator` chain | 可拒绝(`BusiRejection`),不留 seq |
| 语义型 | 定序之中 | 内建(改数据模型 + 协议) | 不适用 |
| 旁路型 | 定序之后 | Kafka 消费组 | 不影响投递,自行重试 |

准入必须同步,是因为一旦分配 seq 再拒绝,会话流里会留下空洞,客户端按 seq 排序会
永远等一个不来的序号。语义型 hook 不了,是因为删除/改写原行在归档后无法一致地
生效(见撤回)。旁路型用消费组,故障域、可重放、按 conv 有序、独立发版四项都优于
函数 hook。

### 准入:校验与内容

`Service.Send` 的顺序是 **解码 → 校验 → 投递**:

- `ingress.Validator` 实现为 `Chain{Rules, ContentRules}`,首个 `BusiRejection`
  短路,其他 error 上抛;开关 `validation.enabled`。
- 解码失败直接 `InvalidArgument`,不进 Validator —— 报文畸形与业务拒绝的重试语义
  不同。
- 投递的是原始 `req.Body`,不是重新编码的 `Content`:避免未知字段丢失,也避免同一条
  消息在链路上出现两种字节表示。

`Rules` 按顺序判定,状态全部读 `conv`:

| # | 规则 | 状态来源 | 拒绝码 |
|---|---|---|---|
| 1 | 未被全局封禁 | `user_ban` | `BLOCKED`(102) |
| 2 | 单聊:必须是双方之一 | 由 `conv_id` 推导,不查库 | `NOT_IN_GROUP`(100) |
| 3 | 群存在且未解散 | `conv.state` | `CONV_NOT_FOUND`(103) |
| 4 | 在群 | `conv_member.state = 1` | `NOT_IN_GROUP`(100) |
| 5 | 未被禁言 | `conv_member.muted_until` | `MUTED`(101) |

`conv.Store` 是会话状态的唯一写入方;退群/被踢只改 `state`(2=退群,3=被踢),不删行。
禁言与封禁都是截止时间戳,到期自动解除。

内容审核分两级:L1 本地规则(敏感词、长度、格式、频率)在准入同步完成,返回
`CONTENT_REJECTED`(104);L2 外部审核走旁路,10–100ms 的 HTTP 不能放在发送链路,
处置手段是事后撤回。服务端要审核就必须能解码 body,所以基础消息类型属于协议;
`custom{type,payload}` 是显式逃生舱 —— 用了它,这一类消息放弃服务端审核,责任在业务方。

### 语义:撤回

撤回 = 追加一条 `kind="revoke"` 的消息,body 是 `Revoke{target_seq,target_sender,mode}`。
原因不是偏好,是归档架构:消息原文在对象存储里,对象不能原地修改;热表只保留 90 天。
改写原行在冷区要么改不动,要么冷读仍返回原文,造成数据泄露。

| 消息位置 | 改写原行的后果 |
|---|---|
| 热区(90 天内) | 改一行,可行 |
| 冷区(90 天以上) | 热表没有这行,改不动;重写归档对象可能牵动几千条别人的消息 |
| 冷区且不重写 | 冷读返回未撤回的原文 → 数据泄露 |

追加方案在热区冷区行为一致,归档照常,`seq` 流保持只追加;代价是客户端要合并。

**窗口是架构边界。** `revoke_window` 默认 2 分钟,上限不超过热窗口;超窗口直接
`REVOKE_EXPIRED`(106)。后台 `admin_revoke_window` 默认 90 天(热表保留期);超出窗口
同样返回 `REVOKE_EXPIRED`,热表里查不到目标行则返回 `REVOKE_NOT_FOUND`(ingress
BusiCode 8,网关映射为 `NOT_FOUND`)。

**入口独立。** 本人撤回走 `CMD_REVOKE` → `IngressService.Revoke`;后台走
`AdminRevoke` + 调用方白名单 + ctx 里的 `admin` 标记。`SendRequest` 没有 kind,
客户端不能伪造事件或撤回记录。`target_sender` 由服务端查库填写,不能让客户端给。

**判定与幂等。** `RevokeRules` 只允许撤回自己的 `kind=""` 用户消息;会话事件、撤回记录、
卡片更新都不可再撤。`SendAck` 只表示 seq 已分配,目标可能还没被 store 落库;查不到时默认
重试 4 次、每次 40ms(最多多花 120ms),仍查不到返回 `ErrTargetNotStored`,网关翻成
`TIMEOUT`,客户端用同一个 `cmid` 重发是安全的。重复撤回幂等。

**客户端合并契约。** 收到 `revoke` 就把本地 `target_seq` 标记为已撤回;目标不在本地
就记待定墓碑,之后补到那条消息时应用。历史按 seq 升序应用,撤回记录的 seq 永远大于
目标。**永远不要删除或清空原文** —— 否则换设备重拉会出现两端不一致。重复撤回什么都
不用做。

后台撤回复用同一个 kind,只把 `mode` 设为 `MODERATION`;记录里的 `sender` 是操作人,
原发送者在 `target_sender`。`reason`(稳定短标识)与 `case_ref` 写进记录,业务方用
消费组读 `kafka-seq` 即可审计,不需要新表。

### 已读:独立状态,不进消息流

已读位置是 `conv_read(conv_id, uid, last_seq, updated_ts)`,主键 `(conv_id, uid)`。
一条已读若做成消息,万人群每条消息会产生一万条已读记录、占一万个 seq —— 那不是记录
状态,是制造流量。

只有一条写规则:

```sql
SET last_seq = GREATEST(conv_read.last_seq, EXCLUDED.last_seq)
```

多端并发上报时,后到的旧位置不能把位置拉回去;`updated_ts` 也只在真的前进时更新。
**不要 clamp 到 `conv_seq`**:它是定序器的周期快照(默认 4 秒),刚发完就上报已读会
被截成旧值,而未读数不会自己恢复。未读数的负数由 `ListDialogs` 的
`GREATEST(last_seq - last_read_seq, 0)` 兜住。

`MarkRead` 落库后,单聊实时回执经 NATS `linkx.read.receipt` 发出,pusher 推
`kind="read"`;群聊不推。`GetReads` 有 200 个 uid 上限,只是丢包兜底。已读不占 seq、
不进历史、不进归档。

### bot 与通话记录:`SendAsService`

bot 没有长连接,收靠消费组,发靠 `SendAsService`。骨架不引入 bot 概念:bot 就是一个
uid,`conv_member` 里一行普通成员,`Rules` 照常校验。服务间身份由 `internal/caller`
的令牌 + 方法白名单提供,默认拒绝。`SendRequest.uid` 只能由网关填,业务服务不能在这条
路径上自报 uid;它们只能走 `SendAsService`,由 caller 配置限定能代表谁。真正要设计的
是 `SendAsService` 的授权模型:

| 调用方 | `uid` | `content` | 效果 |
|---|---|---|---|
| bot | `10086` | `["*"]` | 只能以 10086 发任意消息 |
| 通话服务 | 不配 | `["call"]` | 能以任意 uid 写,但只能写通话记录 |
| 网关 / pusher | 不配 | 不配 | 调不到这个 RPC |

「`uid` 不配 + `content` 是 `*`」是启动错误。通话服务用 `call_id` 作 `cmid`:一次通话
只该有一条记录,写库失败后重发是常态,幂等是必需。

通话的信令(SDP/ICE/DTMF)走独立通道,不进消息流;结束后由通话服务写一条
`Content.call`,群通话只写一条并用 `participants` 表达参与者。`call_id` 关联通话详单,
IM 不存 CDR。

### 旁路:统计 / 计费 / 审计

接入即 `bizevent` 消费组,组名必须带 `linkx-biz-` 前缀(`linkx-biz-<service>`),避免与
`linkx-sequencer` / `linkx-pusher` 抢分区。三种 `Policy` 对应三种业务语义:

| Policy | 语义 | 适合 |
|---|---|---|
| `Skip` | 失败就跳过,交 `OnDead` | 统计 |
| `Retry` | 无限重试,30s 封顶 | 计费/审计(宁可落后,不可丢) |
| `RetryThenSkip` | 重试 N 次后跳过 | 搜索索引 |

业务方只有 Kafka 读权限,物理上不能反向改状态。审计里的 `actor_uid` 只有在调用方
鉴权启用后才可信。

## 怎么验证

- `go test ./internal/ingress/...`:撤回规则、后台撤回、`SendAsService`、内容规则。
- `go test ./internal/read/...`:集成测试需要 `PG_TEST_DSN`,覆盖 `GREATEST` 与未读数。
- `e2e -revoke`(需把 `revoke_window` 调短)、`e2e -admin`、`e2e -service`、`e2e -read`。
- `e2e -audit`:业务消费组能读到全量 `kafka-seq`,且不会和骨架组抢分区。

## 相关

- [kind 注册表](kinds.md)
- [ADR 0002:会话状态与 outbox](../../adr/0002-conv-outbox.md)
- [网关协议与命令](../gateway/commands.md)
- [下行推送](pushing.md)
