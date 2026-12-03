---
id: sequencer-invariants
title: 定序不变量
type: reference
status: active
area: sequencer
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: sequencer-operations, storage-schema, message-lifecycle
---

# 定序不变量

> TL;DR:seq 的正确性只靠三条不变量——同一个 conv 只由一个分区、一个 worker
> 按顺序处理;重放确定;会话内 seq 连续无空洞。违反任意一条,结果都是重复
> seq 或客户端永远补不完的空洞。
> 适用:`migrations/0001`–`0017` 的当前实现 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

| # | 不变量 | 由什么保证 | 违反了会怎样 |
|---|---|---|---|
| **I1** | 同一个 conv 的所有 raw 记录,永远由同一个分区、同一个 worker 按顺序处理 | raw 分区键 = `conv_id`;raw 用 `StickyKeyPartitioner`;kafka-seq 用 `ManualPartitioner`;两个 topic 分区数相同且不可变;`conv_seq.partition` 围栏 | 两个 worker 同时发号 → 重复 seq;下游按 `(conv, seq)` 去重会静默吞掉一条 |
| **I2** | 重放是确定性的:同一段 raw 记录,重放任意次得到同一组 `(conv, seq, ts)` | `process()` 不读墙钟、不用随机数;时间取单调不降的 `nextTs` 包络;seq 只由 PG `conv_seq` + raw 顺序决定 | 崩溃重放后 seq 与已发出的不一致 → 重复或丢失 |
| **I3** | seq 在会话内连续无空洞 | 校验发生在写 raw 之前;畸形记录跳过且不占号;没有旁路写 kafka-seq | 客户端“按 seq 补洞”的假设被破坏,补拉永远补不完 |

I3 是对外契约:SDK 断线补拉明确依赖“同一 conv 内 seq 单调且无空洞”。
任何“往消息流里塞一条记录但不占 seq”或“占号但不写”的改动,都是在破坏契约,
而不是省一条消息。

## 细节与证据

### I1:一个 conv 只落一个分区

`internal/ingress/ingress.go` 的 raw producer 用 `StickyKeyPartitioner`,
记录 key 是 `conv_id`。`internal/sequencer/adapter/kafkarun/runner.go` 写
kafka-seq 时用 `ManualPartitioner`,分区号直接取 raw 的分区号,不重新哈希。

启动时 `verifyPartitions` 校验三件事:raw 与 kafka-seq 分区数相等;如果配置了
`partition_count`,还必须等于它(默认 64)。不一致直接拒绝启动,不会等到
produce 才失败。

第二道守卫在快照事务里:`conv_seq.partition` 记录上一次写该行的 raw 分区。
`upsertConvSeq` 的 `WHERE` 只允许同一分区(或迁移前的 `NULL`)更新,并且
`last_seq` 不能回退。条件不满足时该行不出现在 `RETURNING` 里,事务回滚,
返回 `ErrConvSeqConflict`,worker 放弃分区、进程退出。宁可停,也不产生第二套 seq。

`seq_ckpt` 必须按分区数预先 seed(`migrations/0002` 当前硬编码 0–63)。
分区号超出 seed 范围时 `Claim` 返回 “not seeded”,该分区无法启动。

### I2:重放确定性

`Worker.process` 的输入只有 raw 记录和当前内存状态:

- 记录时间戳不取 `time.Now()`,而是 `nextTs = max(上一条 nextTs, 本条 ts)`;
- 去重命中只依赖记录自身的 ts(`now - v.ts <= window`),重放时窗口判断一致;
- 会话 seq 只由 PG 的 `conv_seq` 和 raw 顺序决定,不依赖成员关系、配置或随机数。

快照前必须 `drain()`:等本 worker 已 emit 的记录全部被 kafka-seq 确认,再构建
`Snapshot`。否则检查点会越过尚未落盘的记录,崩溃后丢数据。快照事务用 epoch
CAS 推进检查点,旧 owner 的快照返回 `ErrFenced`。

重放会重新 emit 崩溃前已经 emit 过的记录,但同一个 raw offset 得到同一个
`(conv, seq, ts)`,值与第一份逐字节相同。kafka-seq 里因此可能出现同
`(conv, seq)` 的两条记录;store 的主键 `(conv_id, seq)` + `ON CONFLICT DO
NOTHING` 吸收它,push 端由客户端按 seq 去重。

### I3:seq 连续无空洞

校验在 `ingress.Service.Send` 里完成,被拒绝的消息根本不进 raw。sequencer 对
缺 `conv` / `sender` / `cmid` 的畸形记录只回 `invalid`,不分配 seq。kafka-seq
只有 sequencer 的 sink 一个写入者。

新功能准入规则:任何要进会话流的记录(`conv_event`、`revoke`、`card_update`
以及未来的事件)都必须走 ingress → raw → sequencer。不允许直接 produce
kafka-seq,也不允许“只推控制帧、不落流”来替代状态更新。这类记录占 seq 是
设计的一部分,不是浪费。

### 13 条实现守卫

三条核心不变量落到代码,可以拆成下面 13 条可检查的守卫。改 sequencer 前逐条
确认没有绕过它们。

| # | 守卫 | 代码位置 |
|---|---|---|
| 1 | 产出只依赖 raw 记录,不用 `time.Now()` / 随机数 | `Worker.process`;`nextTs` 单调包络 |
| 2 | produce 报错整体放弃本批剩余记录,不跳过继续 | `onAck` → `setFailLocked` → `Run` 返回错误 |
| 3 | 快照前排空在途 produce;未持久化的会话不被淘汰 | `trySnapshot` → `drain`;`conv.dirty/inflight` + `evictConvs` |
| 4 | 去重命中时等原消息 ack 后才回复 | `process` 的 `acked` 判断与 `pending` |
| 5 | raw 不 compact、保留 ≥72h、分区数固定 | 运维约束,见 [operations](operations.md) |
| 6 | 僵尸实例的快照被拒 | `pgstore.Snapshot` 第一条语句的 epoch CAS |
| 7 | raw offset 必须连续 | `handleBatch` 的 offset gap 检查 |
| 8 | 去重命中规则只依赖记录自身时间戳 | `dedupTable.get`,重放与首次处理一致 |
| 9 | 去重窗口覆盖 produce 交付预算 | `Config.setDefaults`:`DedupWindow ≥ 2×DeliveryTimeout` |
| 10 | 一个 conv 只由一个分区处理;分区数启动时校验 | `kafkarun.verifyPartitions` |
| 11 | 同一个 conv 的 seq 不被两个分区写 | `pgstore.Snapshot` 的 `upsertConvSeq` 围栏 → `ErrConvSeqConflict` |
| 12 | 等 seq 回复有上限 | ingress `ReplyTimeout`;relay `DeliverTimeout` |
| 13 | 非用户记录跨内存窗口重投仍拿回原 seq;已定序的 outbox 行不再 produce | `prefetch` + `seq_evt_dedup`;`conv_outbox.seq` + `relay.deliverOne` |

### franz-go 回调顺序

实际顺序是:`OnPartitionsAssigned` → 拉取组 offset → `AdjustFetchOffsetsFn`
→ 开始消费。最初的实现假设 adjust 先于 assigned,首次分配时会找不到 claim
而 fatal,导致无限重启。

现在 `Claim` 是**按分区惰性、幂等**的(`claimFor`):两个回调谁先到谁创建,
另一个复用同一个 epoch。`stop()` 无论是否存在 worker 都丢弃 claim,下一次
归属重新 `epoch++`。如果 adjust 没有覆盖某个分区,起点落在重置位置,
worker 的 offset 连续性检查会立刻失败,而不是静默继续。

这依赖 franz-go 的内部顺序。升级版本时重新核对 `consumer_group.go` 的
`setupAssignedAndHeartbeat` / `fetchOffsets`;e2e 只覆盖当前版本的行为。

## 怎么验证

```bash
go test -race -count=20 ./internal/sequencer/
```

重点测试:`TestReplayAfterCrashIsDeterministic`(崩溃重放)、
`TestZombieIsFenced`(epoch 围栏)、`TestProduceFailureStopsRemainingBatch`、
`TestPendingReplyWaitsForOriginalAck`、offset 空洞、畸形记录、事件跨窗口重投。

真实 Kafka 上的分区交接由 `e2e/ -rebalance`(18 条断言)覆盖:扩缩容、
`kill -9` 后的交接、交接窗口零丢失。启动后确认日志出现
`partition mapping verified`,并核对 raw / seq / expected 三个数。

手工破坏分区映射(测试环境)应得到 `ErrConvSeqConflict` 并退出,而不是静默
重号。完整演练步骤见 [定序器运维手册](../../runbooks/sequencer.md)。

## 相关

- [定序运维与恢复](operations.md)
- [存储 schema](../storage/schema.md)
- [一条消息的一生](../../overview/message-lifecycle.md)
