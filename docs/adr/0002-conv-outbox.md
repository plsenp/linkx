---
id: adr-0002-conv-outbox
title: ADR 0002: 会话状态与 outbox
type: adr
status: active
area: conv
owners: shen
updated: 2026-12-04
related: messaging-business
---

# ADR 0002: 会话状态与 outbox

> TL;DR:会话状态变更和「待发事件」在同一个 PG 事务提交;提交后同步投递,失败留给
> relay 扫描。事件占 seq,进入会话时间线;客户端以状态为准,事件只是提示。

> 状态:已采纳 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## Context

会话状态(成员、角色、禁言、封禁、解散)由 `conv.Store` 唯一写入。校验必须在写 raw
之前读到已提交的状态,否则「刚加的人发消息」会被误拒;同时,状态变更要在会话时间线
上留下一条 `conv_event`,客户端靠它更新成员列表、群名、禁言状态。

这带来两个不能同时用朴素写法满足的要求:

1. **状态与事件不能一个成功、一个丢失。** 先写 PG 再发 Kafka,进程在两步之间崩溃就
   会出现「已退群但流里没有事件」;先发 Kafka 再写 PG,则可能事件已进流而状态回滚。
   PG 与 Kafka 没有跨系统事务,不能靠双写解决。
2. **事件必须排在后续用户消息之前。** 管理接口返回后客户端立刻发消息,如果事件还在
   等定时扫描,时间线会变成「先说话,后入群」,与客户端看到的状态矛盾。

早期的纯异步 relay 正是第二种故障:事件最终会到,但顺序已经反了。

## Decision

采用 **transactional outbox**,并把「提交后同步投递」作为协议的一部分:

- `ConvService.*` 在**一个 PG 事务**里修改状态并 `INSERT conv_outbox`;两者同时提交,
  状态没提交就没有事件记录。
- 事务提交后,在接口返回前调用 `relay.DeliverPending(conv)`,投递**该会话所有未投递**
  的 outbox 记录(按 outbox id 升序),而不只是刚写的那一条。上一条失败留下的旧事件
  必须先出去,否则顺序仍然会反。
- 投递 = 写 raw → 等 seq → 标记 `sent_ts`。`cmid` 由 outbox id 派生,固定为
  `evt-<id>`;重投拿到同一个 cmid,由 sequencer 去重后返回同一个 seq。
- 同步投递有独立时限 `event_sync_timeout`(默认 2s),不跟 RPC 的超时走。失败不影响
  操作结果:状态已提交、回滚不了,记录留给 relay 每秒扫描重试。
- relay 有界重试,`MaxAttempts` 默认 10;超限写 `dead_ts` 进死信,必须告警并人工补投。
- `conv_event` **只能由 relay 写**。gateway 的 `SendRequest` 没有 kind,客户端无法
  伪造「X 退群了」。

正常路径的 seq 形态:

```
seq 1  8001 加入群聊   ← AddMember 返回前已经拿到 seq
seq 2  8002 发消息
seq 3  8002 退群
```

## Consequences

- **read-your-writes 成立。** 管理接口返回时状态已提交,后续发送校验读到的是同一份
  数据;事件也通常已经拿到 seq,不会排到后面那条消息之后。
- **状态变更不被通知失败绑架。** Kafka 抖动时,加人/退群最多慢 `event_sync_timeout`;
  返回成功只意味着状态变了,不意味着事件已进 raw。
- **顺序保证有残留窗口。** 同步投递失败或进程恰好在提交后崩溃时,事件仍由 relay 补投,
  顺序会退化成「消息先到、事件后到」。客户端应以状态为准,事件只是提示;这条约束不会
  因为同步投递而消失。
- **重复安全。** 同一 outbox 行的 cmid 不变,重投不会产生第二条消息;失败重试由
  `attempts` / `next_attempt_ts` 控制。
- **`conv_outbox` 成为唯一有两个写入方的表**,但列不相交:`conv.Store` 插入行,
  `conv.Relay` 只更新 `sent_ts` / `seq` / `attempts` / `last_error` /
  `next_attempt_ts` / `dead_ts`。事件内容写一次就不变,状态迁移是单向的。
- **运维负担增加。** `linkx_outbox_pending` 持续增长表示 relay 或 Kafka 有问题;
  `linkx_outbox_dead_total > 0` 表示事件永久丢失,必须人工补投。
- **表会增长。** 已投递记录需要清理/归档策略,否则 outbox 会随状态变更无限累积。

## Alternatives

- **在事务内直接 produce Kafka。** 没有跨系统事务:produce 成功而 PG 回滚,或反过来,
  都会留下不一致;重试还可能产生重复事件。否决。
- **先写 PG,提交后直接 produce,不落 outbox。** 进程在提交与 produce 之间崩溃时事件
  永久丢失,而且无法补投。否决。
- **纯异步 relay(只在定时扫描里投递)。** 实现简单,但「加人后立刻发消息」会稳定出现
  顺序反转,客户端看到的时间线与状态矛盾。这是本项目早期真实出现过的问题,否决。
- **让事件消费者反过来写状态。** 会出现多个状态写入方,破坏「校验读到的 = 变更提交
  的」,并引入消费者重放导致的状态回退。否决。
- **两阶段提交 / XA。** 需要 PG 与 Kafka 都支持分布式事务,运维复杂、故障恢复困难,
  收益只是省掉一张 outbox 表。否决。
- **只投递刚写的一条,不补历史积压。** 前一条失败时后一条会先出去,顺序仍然会反。
  否决。
