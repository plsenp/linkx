---
id: runbook-sequencer
title: 定序器运维手册
type: runbook
status: active
area: sequencer, ops
owners: shen
updated: 2026-12-04
related: sequencer-operations
---

# 定序器运维手册

> TL;DR:上线前确认两个 topic 分区数一致、raw 是 LogAppendTime、`seq_ckpt`
> 已 seed 64 行;日常盯 lag、快照失败、pending、event dedup 错误;任何
> `ErrConvSeqConflict` / `ErrFenced` 或 `raw offset gap` 都要人工介入,
> 不要靠重启掩盖。
> 适用:`cmd/sequencer` 与 core 内嵌 sequencer ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 定序器是**有状态消费者**:消费起点来自 PG `seq_ckpt`,不是 Kafka 组 offset。
  重启后从检查点重放是正常路径,不是故障。
- 一个分区一个 worker,分区内串行;worker 放弃分区意味着本实例内存状态不可信,
  默认行为是进程退出(fail-fast),不是只重启该分区。
- **不要在线改 raw / kafka-seq 的分区数**。这不是性能调参,是数据格式变更。
- 客户端等不到 seq 时,让它用**同一个 cmid** 重发;不要换新 cmid,否则会变成
  两条消息。

## 细节与证据

### 上线前检查

- [ ] raw 与 kafka-seq 分区数相同,且等于配置 `partition_count`(默认 64)。
- [ ] raw:`message.timestamp.type=LogAppendTime`、`cleanup.policy=delete`、
      保留 ≥72h;不要 compact。
- [ ] kafka-seq:`acks=all`、`min.insync.replicas=2`、
      `unclean.leader.election=false`。
- [ ] 三个消费组不同:`linkx-sequencer` / `linkx-store` / `linkx-pusher`。
- [ ] 多实例 `instance_id` 各不相同;一台机器只跑一个 sequencer。
- [ ] PG 四张表存在:`seq_ckpt` / `conv_seq` / `seq_dedup_seg` /
      `seq_evt_dedup`;`seq_ckpt` 恰好 seed 64 行。
- [ ] NATS 可达;ingress 的 `send_timeout` / `ReplyTimeout` 已配置(默认 5s)。
- [ ] `sequencer.shutdown_timeout ≥ persist_timeout`(15s)。
- [ ] 显式配 `partition_count`,不要只依赖“raw==seq”的相等校验。
- [ ] 队列按 `queue_batches × 4MiB` 与 `queue_max_bytes` 一起估;
      `max_pending_entries` 按进程内存预算调小。

建表:

```bash
./scripts/migrate.sh "$PG_DSN"
```

### 启动与确认

```bash
go run ./cmd/sequencer -config sequencer.json
```

按顺序确认:

1. 启动日志有 `partition mapping verified`,`raw` / `seq` / `expected` 都是 64;
2. 有 `claimed partition` 日志,epoch 递增;
3. 没有 `fatal sequencer error` / `partition abandoned`;
4. 指标里 `linkx_sequencer_snapshot_failures_total` 不增长,
   `linkx_sequencer_pending_entries` 不贴近上限;
5. 消费 lag 开始下降,`seq_ckpt.raw_offset` 前进。

新环境建议先起 sequencer,再给 ingress 放流量;反过来也能工作,只是早期发送
会等到 `ReplyTimeout` 后由客户端重试。

### 日常巡检

| 检查 | 阈值 | 含义 / 处置 |
|---|---|---|
| `linkx_kafka_consumer_lag_group{group="linkx-sequencer"}` | 持续 >1 分钟 | worker 可能已 fatal 或 produce 卡住;查日志与 `inflight` |
| `seq_ckpt.raw_offset` 与 raw 末尾的差 | > 保留期一半 | 快照长期失败,重启会丢数据;先修 PG |
| `snapshot_failures_total` | 持续增长 | PG 不可用 / 慢查询;看 `pg_stat_activity` |
| `pending_entries` / `backpressure_total` | 贴近上限或 >0 | 快照跟不上;查 PG,不要先重启 |
| `event_dedup_errors_total` | >0 | 持久去重已降级;跨窗口重投可能重复 |
| `dedup_entries` / `inflight` | 长期异常高 | 时间包络异常或 kafka-seq 不可用 |
| `linkx_outbox_attempts` / `dead_total` | attempts 持续涨;dead>0 | relay 卡住或事件进死信,人工补投 |
| `ingress_seq_reply_timeouts_total` | 持续出现 | NATS 断 / sequencer 慢,先查链路 |

检查点 SQL:

```sql
SELECT partition, epoch, raw_offset, raw_ts
FROM seq_ckpt ORDER BY partition;
```

### 症状与处置

**客户端一直收不到 ack。** 顺序是:raw 有没有积压 → sequencer 是否在消费 →
NATS reply 是否回来。NATS 只是加速通道,丢了不影响正确性,但会表现为 ack
超时。网关把“可能已写”回成 TIMEOUT 并断连;让客户端用同一个 cmid 重发,
命中去重后拿回原 seq,不要换 cmid。检查 `linkx_ingress_nats_connected` 与
`ingress_seq_reply_timeouts_total`。

**lag 持续上涨 / 分区不消费。** 查 `fatal sequencer error`。worker 放弃分区时,
未设置 `OnFatal` 的 runner 会 panic;`cmd/sequencer` 的钩子会走正常关停并让进程
退出。若有人自定义 `OnFatal` 却没退出,进程仍持有分区但不再读,lag 会无声上涨;
自定义 `OnFatal` 必须保证进程随后退出。

**快照失败但不影响发送。** 这是预期行为:状态回 `dirty`,下个 tick 重试,raw
继续处理。只有检查点长期不前进、与 raw 末尾差超过保留期一半时才需要介入。
先恢复 PG,不要因为 `snapshot_failures` 增长就批量重启 sequencer。

**`ErrFenced`。** 说明该分区的 epoch 已被新 owner 推进,本实例不再可信。通常是
旧 owner 被接管,或暂停后恢复的僵尸实例。若同一实例反复出现,查是否有重复
`instance_id`、旧进程未退出、或部署了两个相同静态成员。

**`ErrConvSeqConflict`。** 这是分区映射漂移,不是 PG 抖动。立即保留日志,
停止写流量,核对 raw / kafka-seq 分区数、`partition_count`、`seq_ckpt` seed,
并检查 `conv_seq.partition` 是否与当前 raw 分区一致。不要直接清表重启,那会
掩盖根因;只有确认要重建时间线时,才走下面的“改分区数”流程。

**seq 跳号。** 先搜 `raw offset gap`。这是 raw 被截断、topic 被重建或消费
起点错误的信号,属于数据丢失级,不能静默跳过。若只是客户端看到推送 seq
不连续,先确认推送可能早于落库、以及客户端是否按 `(conv, seq)` 去重。

**同一 cmid 两个 seq。** 查 `dedup_window` 与 `DeliveryTimeout` 的关系
(必须 ≥2×),再查客户端重试间隔是否超过窗口。事件类还要查
`event_dedup_retain` 是否大于 outbox 重积压时间。

**outbox dead > 0。** 事件重试超限,状态已提交但通知永久丢失。按
`conv_outbox` 行的 `last_error` / payload 人工补投;不要直接删死信行。

**seq 连续性抽查。** 单会话空洞查询:

```sql
SELECT g AS missing_seq
FROM generate_series(
  1, (SELECT max(seq) FROM conv_msg WHERE conv_id = 'g:1')
) g
LEFT JOIN conv_msg m ON m.conv_id = 'g:1' AND m.seq = g
WHERE m.seq IS NULL;
```

正常情况下不应有行。kafka-seq 里可能有同 `(conv, seq)` 的重复副本(重放导致),
`conv_msg` 主键会吸收,查询结果仍应连续。

### 关停与滚动重启

`cmd/sequencer` 收到 SIGTERM 后:`runner.Close` 先停各 worker(等 produce
在途 ack、做最终快照),再关 consumer、最后关 producer;总预算
`shutdown_timeout`。等待进程退出,不要 `kill -9`;即使 kill -9,重放也能恢复,
只是多重放一段。

滚动重启一次只动一个实例,等分区重新分配、lag 回落后再动下一个。形态 A 的
core 关停顺序:先停 gRPC(不再接新消息)→ 等在途请求 → 停 sequencer(最终
快照)→ 关 ingress / 连接。

### 改分区数的唯一姿势(维护窗口)

这是数据格式变更,不是扩容操作。必须:

1. 停写:网关摘流,等 ingress 在途请求结束;
2. 用新分区数重建 `raw` 与 `kafka-seq`;
3. 按新 N 重建 `seq_ckpt`(从 `raw_offset=0` seed);
4. 清空 `conv_seq` / `seq_dedup_seg` / **`seq_evt_dedup`**;
5. 从空流重新累积,再放流量。

`seq_evt_dedup` 必须一起清:它是全局哈希表,清理只按 `allocated_ts`。如果
`conv_seq` 已清零而事件去重键还在,重投会命中旧键、返回旧 seq 且不再 emit,
新时间线会缺事件或 seq 错位。

历史消息仍在 `conv_msg`,但**重启后 conv 的 seq 从 1 重新开始**,与已有历史
seq 冲突。因此生产上这等价于“新集群 + 历史迁移”,不要在正常业务期尝试。

### 演练清单

| # | 操作 | 预期 |
|---|---|---|
| 1 | 把 kafka-seq 建成 32 分区,或把 `partition_count` 配错 | 启动被拒,错误信息指出三个数哪个不一致 |
| 2 | 两个 sequencer 用不同 `instance_id` 抢同一分区,触发 rebalance | seq 不重复、不倒退;交接窗口消息不丢 |
| 3 | 写入过程中 `kill -9`,重启 | `conv_msg` 中同一 conv 的 seq 无重复、无空洞 |
| 4 | PG 停 30s 再恢复,期间继续写 | 发送不中断;恢复后检查点追上,seq 连续 |
| 5 | 阻断/丢弃 NATS 回复,客户端超时后用同 cmid 重发 | 拿回原 seq,`conv_msg` 只有一条 |
| 6 | 测试环境手工让同一 conv 出现在两个分区 | `ErrConvSeqConflict` → 进程退出,不静默重号 |
| 7 | 删除 raw 的一段(或重建 topic) | `raw offset gap` fatal,不静默跳过 |
| 8 | 事件已定序后把 outbox 行改成 `sent_ts=0` **且 `seq=0`**,等超过内存窗口再重启 relay | 重投回原 seq,`conv_msg` 只有一条。只改 `sent_ts` 会走 `seq>0` 短路,覆盖不到持久去重 |
| 9 | 把 outbox 行 `seq` 置为已分配号、`sent_ts=0` | relay 只补标记,不产生新的 kafka-seq 记录(防御性/手工恢复路径) |

### 验证边界

已测:`go test -race -count=20 ./internal/sequencer/`;pgstore 集成测试;
`e2e/ -rebalance` 的扩缩容、`kill -9` 交接与零丢失。未测:PG 长时间不可用、
长时间网络分区、反复 rebalance。`conv_seq` 尚无归档策略;当前是进程级
fail-fast,分区级重启还在待办;`natsreply` 吞掉 Publish 错误,缺少计数。

## 怎么验证

```bash
go test -race -count=20 ./internal/sequencer/
PG_TEST_DSN='postgres://...' go test ./internal/sequencer/adapter/pgstore/ -v
```

演练 1、3、6、7 必须能在测试环境稳定复现;演练 8、9 覆盖 outbox 的两层防御。
日常以 `seq_ckpt.raw_offset` 前进、lag 回落、`snapshot_failures` 不增长作为
健康标准。理论解释与失败模式见
[定序运维与恢复](../reference/sequencer/operations.md)。

## 相关

- [定序运维与恢复](../reference/sequencer/operations.md)
- [定序不变量](../reference/sequencer/invariants.md)
