---
id: adr-0001-rewrite-sequencer
title: ADR 0001: 重写定序器
type: adr
status: active
area: sequencer
owners: shen
updated: 2026-12-04
related: sequencer-invariants
---

# ADR 0001: 重写定序器

> TL;DR:linkx 从 imx 重写的唯一核心动机是 seq 分配。imx 的“ingress 预分配 +
> 应用层单写者”把顺序放在校验之前,天然产生凌乱分配与重号风险;linkx 改为
> “raw 分区消费者按顺序分配 seq”,单写者由 Kafka 分区归属保证。
> 适用:定序架构与迁移决策 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## Context

上一代实现(imx)的 seq 分配方案是“ingress 预分配 + 应用层单写者”:

- ingress 在**校验之前**从 PG 预分配一段 seq(如 1000 个),再校验成员、再
  produce;
- 同一个 conv 必须落同一个 ingress 实例(按 `conv_id` 哈希),否则无法保证
  不重号;
- Redis 记 `conv:seq`,PG 记预分配水位;块用不完就跳号。

它的问题不是“不够快”,而是**顺序天生是反的**:seq 必须在校验前分配(否则
ack 等不到号),produce 又必须在 seq 之后——于是“校验失败”会留下凌乱的分配
状态。具体症状:

| 症状 | 根因 |
|---|---|
| 对不存在的 conv 也留下 `conv_seq` 行 | 分配发生在校验之前 |
| 建群后第一条消息发不出 | 分配成功但后续校验失败,负缓存放大窗口 |
| 并发加人/退群死锁 | 分配路径要读 `conv.last_seq` 并锁行(`FOR SHARE` 升级排他锁) |
| 客户端看到跳号、未读数虚高 | 块预分配,未用完的号永远空着 |
| 网关重试会阻塞同分片其它会话 | ack 必须等 seq 分配完成,重试语义无处安放 |
| 多实例靠应用层哈希保证“conv 单写者” | 单写者是约定,不是基础设施保证 |

最后一条是根本问题:应用层哈希可以写对,但它无法在分区数变化、实例扩缩容或
部署漂移时**被基础设施强制**。而重复 seq 是消息身份冲突,下游按
`(conv_id, seq)` 去重会把后到的一条静默吞掉——这正是重写要根除的故障类型。

## Decision

把 seq 分配从“应用层预分配的资源”换成“有序流上的确定性状态机”:

1. **ingress 只做校验 → 写 raw**,不分配 seq。被拒绝的消息根本不进流。
2. **seq 由 raw 分区的消费者(sequencer)在按顺序处理记录时分配**。每条 raw
   记录处理一次或多次,结果相同:`conv.last++` → emit kafka-seq。
3. **单写者由 Kafka 分区归属保证**,不靠应用层哈希。raw 的 key 是 `conv_id`,
   raw 与 kafka-seq 的分区数相同且固定,sequencer 用 `ManualPartitioner`
   把记录写回同一个分区号。
4. **状态 = 内存状态机 + 周期快照(epoch 围栏)**。崩溃后从 PG 检查点重放,
   重算出的 seq 与崩溃前逐条相同。
5. **三条不变量成为系统契约**:一个 conv 一个分区/worker 按序处理;重放确定;
   会话内 seq 连续无空洞。实现见 [定序不变量](../reference/sequencer/invariants.md)。

关键取舍是:不追求“分配更快”,而是让顺序只依赖 raw 记录。`process()` 不读
墙钟、不用随机数,时间取单调包络,因此重放是纯函数。代价从“分布式协调”
转移到三条不变量的维持上,运维约束(固定分区数、raw 保留期、消费组隔离)
成为硬约束。

## Consequences

正面:

- 校验失败不再留下 seq 副作用;建群后第一条消息可以正常发出。
- 不发号给不存在的 conv,不产生空号;客户端“按 seq 补洞”成立。
- 分区归属、epoch 围栏、`conv_seq.partition` 围栏把“单写者”从约定变成
  数据库和启动校验能拦的约束。
- 崩溃重放的重复由下游 `(conv_id, seq)` 主键吸收,不需要分布式事务。

代价与边界:

- **分区数不可在线改**。改分区数会改变 conv→分区映射,必须停写、重建两个
  topic、重建/迁移 `seq_ckpt` 与 `conv_seq`、清空去重表。详见
  [定序运维与恢复](../reference/sequencer/operations.md)。
- 每个分区一个 goroutine、分区内串行,吞吐 = 分区数 × 单 worker 速率;
  要提高只能加分区,不能在线加。
- 4 秒快照间隔决定崩溃后的重放量;快照失败只影响恢复时间,不影响正确性。
- 重放会在 kafka-seq 里产生同 `(conv, seq)` 的重复副本,store 与客户端必须
  保持幂等。
- 事件(outbox)跨内存去重窗口的重投需要 `seq_evt_dedup` 持久去重;这是
  重写后为覆盖无界重试补上的机制,不是最初三条不变量的替代品。

## Alternatives

**修补 imx:把校验挪到分配之前。** 不可行。ack 需要 seq,而 seq 分配又要等
produce;把校验放前面只是把“分配后校验失败”换成“分配前校验通过、produce
失败后重试”,仍需要一套幂等去重,且应用层单写者问题原样保留。

**每个 conv 一个 PG 序列 / 行锁自增。** 正确性容易证明,但每条消息一次
`UPDATE ... RETURNING` 会把定序吞吐锁在 PG 单行写入上;热点会话直接成为瓶颈,
且失败重试仍要额外去重。当前方案把顺序放在 Kafka 分区内,PG 只做周期快照。

**单一全局 sequencer。** 实现最简单,但单点吞吐与可用性都不够;扩成多实例
又回到“谁拥有哪个 conv”的协调问题。Kafka 消费组的分区归属天然提供了这个
协调,且 rebalance 有成熟语义。

**应用层分布式锁 / Redis 单写者。** 可以把“同一 conv 同时只有一个写者”做成
运行时约束,但锁的租约、时钟、故障恢复都要自己证明;分区数漂移时仍会静默
重号。把不变量下沉到 topic 分区与 PG 围栏,失败模式更少。

**流处理框架(Flink / Kafka Streams)。** 状态机、检查点、重放都是现成的,
但引入一整套运行时与运维面;本项目的定序逻辑只有“去重 + 自增 + 快照”,
自研一个单 goroutine worker 的复杂度更低,也更容易把不变量写进测试。

## 验证

- `go test -race -count=20 ./internal/sequencer/` 覆盖确定性重放、僵尸围栏、
  produce 失败、去重窗口、offset 空洞、畸形记录、快照失败重试、事件跨窗口
  重投。
- `e2e/ -rebalance` 18 条断言验证扩缩容、`kill -9` 后的分区交接与交接窗口
  零丢失。
- 演练清单(分区数不一致启动失败、双 owner 不重号、崩溃重放一致、丢 NATS
  回复、raw 截断 fatal 等)见
  [定序器运维手册](../runbooks/sequencer.md)。

## 相关

- [定序不变量](../reference/sequencer/invariants.md)
- [定序运维与恢复](../reference/sequencer/operations.md)
