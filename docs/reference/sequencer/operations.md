---
id: sequencer-operations
title: 定序运维与恢复
type: reference
status: active
area: sequencer, ops
owners: shen
updated: 2026-12-04
related: sequencer-invariants, runbook-incident, storage-schema
---

# 定序运维与恢复

> TL;DR:内存状态是权威,PG 是周期快照,kafka-seq 是输出;恢复靠
> `Claim` 的 epoch 围栏和 raw 重放。分区数、raw 保留期、去重保留期都是硬约束,
> 在线改分区数会破坏 conv→分区映射,必须停写重建。
> 适用:`cmd/sequencer` 与 core 内嵌 sequencer,`migrations/0001`–`0017`
> ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

| 状态 | 存在哪 | 谁写 |
|---|---|---|
| 会话 `last_seq`、窗口内 cmid 去重、待持久化条目 | Worker 内存 | Run goroutine(`dedup`/`pending` 另受 `mu` 保护) |
| 检查点 + epoch、`conv_seq`、去重段、事件持久去重 | PostgreSQL | 快照事务 |
| 已定序记录 | kafka-seq | producer |

三条运行时保证:

1. **输出只依赖 raw 记录。** `process()` 不读墙钟、不用随机数;`ts` 取单调
   不降的时间包络。重放同一条记录必然得到同一个 `(conv, seq, ts)`。
2. **快照前 drain。** `trySnapshot` 先等本 worker 的在途 produce 回调完成,
   否则检查点会越过尚未落盘的记录。
3. **epoch 栅栏。** `Claim` 原子地 `epoch++`;快照第一条语句带
   `WHERE epoch = $2`,0 行受影响返回 `ErrFenced`,僵尸实例写不进任何东西。

## 细节与证据

### 一个分区的一生

```
Claim(epoch++)
   │
loadDedup(按 raw_ts - window 恢复去重段)
   │
Run: 批次 → prefetch(会话 seq / 事件去重)→ process(去重 → last++ → emit)
   │  tick(4s)→ drain → buildSnapshot → 异步 PG 事务
   │
revoke / lost / fatal
   │
最终快照(尽力)→ 退出;新 owner 从检查点继续
```

恢复时 `Claim` 单语句读出 `(raw_offset, raw_ts)`,先
`LoadDedupSegs(since = raw_ts - window)` 重建窗口内去重表(只有 ack 过的条目
会进快照),再从 `raw_offset` 重放。缓存未命中的会话由 `prefetch` 合并成一次
`LoadConvSeq` 批量查询。

重放上限 = 上次成功快照到崩溃点之间的 raw 量 = `写入速率 × 快照间隔`
(最坏再加一次快照失败的时间)。4s 快照间隔兑换的是恢复时间,不是正确性。

### 失败路径

| 事件 | 处理 | 是否正确 |
|---|---|---|
| produce kafka-seq 失败 | 记 `failErr`,停止本批剩余 emit,worker 退出并放弃分区 | 重放后 seq 相同;继续跑才会产生“写了一半”的洞 |
| PG 快照抖动 | 状态回 `dirty`,下个 tick 重试,raw 继续处理 | 最多多重放一段 |
| 快照 epoch 失配(`ErrFenced`) | 放弃分区,不做最终快照 | 新 owner 已接管 |
| `conv_seq` 分区冲突(`ErrConvSeqConflict`) | 放弃分区,进程退出 | 宁可停,不产生第二套 seq |
| raw offset 不连续 | 立即 fatal | 数据丢失级告警,不能静默跳过 |
| 畸形 raw 记录 | 回 `invalid`,不占 seq | 不产生空洞 |
| NATS 回复丢失 | 调用方超时;同 cmid 重发命中去重拿回原 seq | 只是延迟,不影响正确性 |
| outbox 事件跨窗口重投 | 持久去重返回原 seq、不再 emit;relay 见 `seq>0` 连 produce 都跳过 | 两层防御 |
| 持久去重查询失败 | **降级**:记 Error + `EventDedupErrors`,本批只靠内存窗口,不放弃分区 | 可用性优先;跨窗口重投可能重复,靠告警发现 |
| 全部 sequencer 不可用 | ingress produce 成功但等不到 seq → 超时;重试命中去重 | 保留期内恢复可继续;超过 raw 保留期则 raw 丢失 |

失败后的三种结局必须分清:PG 失败继续跑;produce 失败整体放弃;`ctx` 取消做
最终快照后交出分区。`ErrFenced` / `ErrConvSeqConflict` 即使发生在关停期间也要
透出,因为状态已经分叉,静默退出会让下一次启动从错误状态继续。

### 运维硬约束

| # | 约束 | 违反的后果 |
|---|---|---|
| O1 | raw 与 kafka-seq 分区数**相同且固定** | 写不存在的分区;同一个 conv 跨分区 → 重复 seq |
| O2 | `seq_ckpt` seed 行数 = 分区数 | 未 seed 的分区无法 `Claim`,启动失败 |
| O3 | **不允许在线改分区数**;必须停写 → 重建两个 topic → 重建/迁移 `seq_ckpt` 与 `conv_seq` → 清空 `seq_dedup_seg` 与 `seq_evt_dedup` → 再启动 | 就地扩分会改变 conv→分区映射;残留事件去重键会让重投返回旧 seq 且不再 emit |
| O4 | raw 必须 `message.timestamp.type=LogAppendTime` | 时间包络不再单调,去重窗口与撤回窗口失真 |
| O5 | raw 保留期 ≥ 最长停机重放窗口(建议 ≥72h);`cleanup.policy=delete`,不 compact | 截断后 offset 不连续 → fatal,数据丢失级 |
| O6 | kafka-seq:`acks=all`、`min.insync.replicas=2`、`unclean.leader.election=false` | 已 ack 的 seq 记录丢失 → 空洞 |
| O7 | 三个消费组必须不同;sequencer 多实例 `instance_id` 各自唯一 | 抢分区 / rebalance 风暴 |
| O8 | 一台机器不要跑多个 sequencer;队列上限取 `queue_batches × 4MiB` 与 `queue_max_bytes`(默认 256MiB/分区)的先到者,另有 `max_pending_entries`(默认 200 万/分区)硬上限 | OOM → 写路径停摆 |
| O9 | 生产显式配置 `partition_count`(默认 64),与 `0002` seed 对齐 | 只校验 raw==seq,发现不了两个 topic 一起被扩到 128 |
| O10 | `sequencer.event_dedup_retain`(默认 7 天)必须大于 outbox 的重试/死信地平线 | 积压超过保留期的事件重投仍会拿到第二个 seq |

O10 的一个常见误解:`RelayConfig.Retain`(默认 24h)**只清理已投递
(`sent_ts>0`)或已死信(`dead_ts>0`)的行**。未投递行按 `next_attempt_ts`
退避,不会被 24h 清掉;它们的重投窗口由 `event_dedup_retain` 兜底。

### 容量参数与上界

启动日志有一行 `sequencer capacity`,列出单进程的最坏情况上界(不是稳态占用)。

| 键 | 默认值 | 说明 / 上界 |
|---|---|---|
| `sequencer.dedup_window` | 5m | 内存去重窗口,条目约 74B;必须 ≥ 2×DeliveryTimeout(30s → 下界 60s) |
| `sequencer.snapshot_interval` | 4s | 崩溃后重放窗口 |
| `sequencer.persist_timeout` | 15s | 单次 PG 快照事务时限 |
| `sequencer.shutdown_timeout` | 20s | 必须 ≥ `persist_timeout`(15s),且小于 rebalance 超时 |
| `sequencer.max_convs` | 1<<20 / 分区 | 会话缓存软上限,约 96B/会话;单次最多淘汰扫描 8192 个 |
| `sequencer.queue_batches` | 256 / 分区 | poller→worker 队列批数 |
| `sequencer.queue_max_bytes` | 256MiB / 分区 | 队列字节上限,实际 dispatch 的暂停阈值 |
| `sequencer.max_pending_entries` | 2,000,000 / 分区 | 去重新增 + 事件新增 + 脏会话;约 100B/条 |
| `sequencer.event_dedup_retain` | 7 天 | `seq_evt_dedup` 保留期 |
| kafka-seq producer buffer | 512MiB | `ProducerMaxBufferedBytes`;达到后 produce 阻塞,形成背压 |
| ingress `send_timeout` / `ReplyTimeout` | 5s | 等 seq 回复的上限 |
| relay `DeliverTimeout` | 3s | 单条 outbox 投递上限 |

默认 64 分区、`queue_batches=256` 时,日志里的 `raw_queue_ceiling_mb` 约 64GB
——它只按“批数 × 4MiB”估算,是理论值;dispatch 在 `queue_max_bytes` 处暂停,
64 分区队列实际上界约 16GiB。待持久化状态另有约 12.8GB 上限。两者都远大于
稳态(队列通常几乎空、dirty 会话远少于 `max_convs`)。要接近这个量级时先调小
配置或拆实例,而不是加机器。`max_memory_mb` 可在启动时校验 conv 缓存 + 队列
上界,超限拒绝启动。

### 监控与告警

| 指标 / 日志 | 含义 | 告警建议 |
|---|---|---|
| `linkx_kafka_consumer_lag_group{group="linkx-sequencer"}` 或 `seq_ckpt.raw_offset` 停滞 | sequencer 没消费或 produce 卡住 | 持续 >1 分钟 |
| 检查点与 raw 末尾的差 | 快照长期落后 | > 保留期一半 |
| `linkx_sequencer_snapshot_failures_total` | PG 快照失败 | 持续增长查 PG |
| `linkx_sequencer_event_dedup_errors_total` | 持久去重查询失败(已降级) | >0 即查 PG;持续增长说明跨窗口重投可能重复 |
| `linkx_sequencer_pending_entries` / `linkx_sequencer_backpressure_total` | 待持久化条目 / 达到硬上限暂停消费 | 持续上升或 backpressure>0 查快照 |
| `linkx_sequencer_stage_seconds{stage=raw_age,emit_ack,reply,prefetch,process,snapshot,total}` | 各阶段耗时 | p99 异常先定位阶段 |
| `linkx_sequencer_dedup_entries` / `inflight` / `duplicates_total` | 去重表、在途量、重投比例 | 明显偏离窗口内消息量 |
| `linkx_ingress_seq_reply_timeouts_total` / `linkx_ingress_nats_connected` | 等 seq 超时 / NATS 状态 | 持续出现先查 NATS 与 sequencer |
| `linkx_outbox_pending` / `attempts` / `dead_total` | outbox 积压与死信 | attempts 持续涨;dead>0 人工补投 |
| `ErrConvSeqConflict` / `ErrFenced` 日志 | 分区映射漂移 / 双 owner | **立即人工介入** |
| 启动日志 `partition mapping verified` | raw/seq/expected 三数一致 | 每次发布后确认 |

### 实现上的易踩点

| 点 | 事实 |
|---|---|
| `pending` 的键 | 必须是 `(dedupKey, seq)`,不能只用 key。窗口过期后同一 cmid 会拿新 seq,旧回调可能把新重试回复成旧 seq |
| 去重窗口下界 | `DedupWindow ≥ 2×DeliveryTimeout`;`Config.setDefaults` 会抬升并打 Warn。调大 kgo 交付超时必须同步 |
| 会话淘汰 | 只有 `!dirty && !inflight` 才能淘汰,这是缓存未命中时敢直接读 PG 的唯一理由;`MaxConvs` 是软上限 |
| select 随机性 | ctx 取消和批次同时就绪时 select 随机选;batch 分支入口必须再查 `ctx.Err()`,`dispatch` 必须先探 `done` |
| 零拷贝 | `convert` 直接引用 franz-go fetch buffer,一批共享最多 4MiB;队列上限要按批数和字节一起算 |

### 实际实现与设计目标的差异

| 项 | 实际实现 | 边界 / 残余风险 |
|---|---|---|
| `seq_evt_dedup` | 已实现(migration 0011),只覆盖 `kind != ""`;`ON CONFLICT DO NOTHING`;查询失败降级为内存窗口 | 查询失败期间跨窗口重投可能重复;保留期外重投仍可能拿第二个 seq |
| outbox `Retain` | 只清理 `sent_ts>0` / `dead_ts>0`;未投递行不会被 24h 清掉 | 长期积压超过 `event_dedup_retain` 是运维事故,靠 `attempts` / `dead_ts` 告警 |
| relay 退避 | 传输/永久失败统一记 `next_attempt_ts`(1s 起指数退避,封顶 1min)并继续后续记录;`MaxAttempts=10` 后进死信,死信保留 7 天;只有关停/取消才停止 | “Send 成功 → MarkSent 失败”只打 Warn,不增 attempts/last_error,只能靠日志发现 |
| `conv_outbox.seq` | **防御性/手工恢复路径**。正常路径 `seq` 与 `sent_ts` 在同一条 UPDATE 写入,`sent_ts=0` 的行 `seq` 恒为 0 | 它不构成对“Send 成功 → MarkSent 失败”窗口的常态防御;真正的保证是 `seq_evt_dedup` |
| 只读查询 | `readRetry` 最多 3 次,退避 50ms/200ms | 长期 PG 不可用仍会放弃分区 |

### 验证边界与待办

已测:`go test -race -count=20 ./internal/sequencer/`;pgstore 集成测试覆盖
`Claim` / `LoadConvSeq` / `Snapshot` / `LoadDedupSegs` / epoch 围栏 / 幂等重试 /
prune / 未 seed 分区;`e2e/ -rebalance` 覆盖扩缩容与 `kill -9` 交接。

未测:PG 长时间不可用或慢查询、长时间网络分区、反复 rebalance 的稳定性。
待办:`conv_seq` 没有归档策略;当前是进程级 fail-fast,稳定后可做分区级重启;
`natsreply` 吞掉 Publish 错误,至少应加计数。

## 怎么验证

```bash
go test -race -count=20 ./internal/sequencer/
PG_TEST_DSN='postgres://...' go test ./internal/sequencer/adapter/pgstore/ -v
```

发布后按顺序确认:启动日志有 `partition mapping verified`;`seq_ckpt` 64 行且
`raw_offset` 前进;`snapshot_failures` 不持续增长;`pending_entries` 不贴近上限;
`event_dedup_errors` 为 0。故障注入与演练见
[定序器运维手册](../../runbooks/sequencer.md)。

## 相关

- [定序不变量](invariants.md)
- [存储 schema](../storage/schema.md)
- [定序器运维手册](../../runbooks/sequencer.md)
