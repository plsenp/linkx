# sequencer

raw topic → 去重 + 会话内 seq 分配 → kafka-seq。每个 raw 分区一个 Worker(单 goroutine)。

## 目录

```
sequencer/          核心逻辑,只依赖标准库(+ 零依赖的 kafkawire 常量),含单元测试
adapter/pgstore     seq.Store 的 PG 实现;查询在 queries/,sqlc 生成物在 sqlcgen/
adapter/natsreply   回复 ingress 的 NATS 适配
adapter/kafkarun    franz-go 接入:分区归属、Claim 钩子、poller、producer
../kafkawire        raw/kafka-seq 记录头契约(零依赖,生产/消费两侧共用)
../wire/seqrun      sequencer 的进程级装配(WorkerConfig/Runner/指标)
migrations/         PG 表结构与分区 seed
cmd/sequencer       独立进程入口(形态 B);形态 A 内嵌在 cmd/core
```

## 验证状态

- `go build` / `go vet` 通过;`go test -race -count=20 ./internal/sequencer/` 稳定通过。
- 仓库根 `go.mod` 用 `replace github.com/plsenp/gwx => ../gwx`,单独 clone 时需要
  把 gwx 放到兄弟目录;如果父目录有 `go.work`,也可以把本模块加入它的 `use`
  列表。没有 workspace 时直接 `go` 命令即可,不要依赖作者本机的路径。
- `migrations/` 在 postgres:17-alpine 上实测;`pgstore` 有一组集成测试
  (`store_integration_test.go`),覆盖 Claim / LoadConvSeq / Snapshot /
  LoadDedupSegs / epoch 栅栏 / 幂等重试 / prune 删段 / 段窗口过滤 /
  未 seed 分区报错。没有 `PG_TEST_DSN` 时自动跳过,所以无数据库的机器上
  `go test ./...` 仍然可跑:
  `PG_TEST_DSN='postgres://...' go test ./internal/sequencer/adapter/pgstore/ -v`。
- `adapter/kafkarun` 已在真实 Kafka 上验证:`e2e/ -rebalance` 覆盖多实例扩缩容、
  `kill -9` 后的分区交接与交接窗口零丢失;`cmd/sequencer` 作为独立进程跑通了
  e2e 形态 B。升级 franz-go 时仍需对照 `consumer_group.go` 重新核对调用顺序。

## 不变量与代码位置

| # | 不变量 | 位置 |
|---|---|---|
| 1 | 产出只依赖 raw 记录,不用 `time.Now()` / 随机数 | `Worker.process`;时间用单调包络 `nextTs` |
| 2 | produce 报错整体放弃,不跳过 | `onAck` → `setFailLocked` → `Run` 返回错误 |
| 3 | 快照前排空流水线;未持久化的会话不被淘汰 | `trySnapshot` → `drain`;`conv.dirty/inflight` + `evictConvs` |
| 4 | 去重命中时等原消息 ack 后才回复 | `process` 中 `acked` 判断与 `pending` |
| 5 | raw 不 compact、保留 ≥72h、分区数固定 | 运维约束,见下 |
| 6 | 僵尸实例的快照被拒 | `pgstore.Snapshot` 第一条语句的 epoch CAS |
| 7 | raw offset 必须连续 | `handleBatch` 的 gap 检查 |
| 8 | 去重命中规则只依赖记录自身时间戳 | `dedupTable.get`,使重放与首次处理一致 |
| 9 | 去重窗口覆盖 produce 交付预算 | `Config.setDefaults`:`DedupWindow ≥ 2×DeliveryTimeout` |
| 10 | 同一个 conv 只由一个分区处理;分区数固定,启动时校验 | `kafkarun.verifyPartitions`;`docs/seq.md` §4/I1 |
| 11 | 同一个 conv 的 seq 不被两个分区写(分区漂移会被拒绝) | `pgstore.Snapshot` 的 `upsertConvSeq` WHERE 围栏 → `ErrConvSeqConflict` → 放弃分区 |
| 12 | 等 seq 回复有上限,不能无限阻塞调用方 | `ingress.Config.ReplyTimeout`;relay 侧 `RelayConfig.DeliverTimeout` |
| 13 | 非用户记录跨内存窗口重投仍拿回原 seq;已定序的 outbox 行不再 produce | `worker.prefetch` + `seq_evt_dedup`(migration 0011);`conv_outbox.seq`(0012)+ `relay.deliverOne` |

## franz-go 回调顺序(已按源码修正)

franz-go 的实际顺序是:`OnPartitionsAssigned` → 拉取组 offset → `AdjustFetchOffsetsFn` → 开始消费。
最初的实现假设 adjust 先于 assigned,会导致首次分配时 `onAssigned` 找不到 claim 而 fatal(无限重启)。
现在 Claim 是按分区惰性、幂等的(`claimFor`),两个回调谁先到谁创建、另一个复用,拿到的是同一个 epoch。
`stop()` 无论是否存在 worker 都会丢弃 claim,保证下一次归属重新 `epoch++`。
如果 adjust 没有覆盖到某个分区,起点会落在重置位置,worker 的 offset 连续性检查会立刻失败而不是静默继续。
这一行为依赖 franz-go 的内部顺序,升级版本时请重新核对 `consumer_group.go` 中 `setupAssignedAndHeartbeat` / `fetchOffsets`。

## 相对上一版设计的调整(有意为之)

1. **不用 `Flush`,改为按 Worker 统计在途数。** franz-go 的 `Flush` 是全 client 级别,
   8 个分区共享 producer 时会被其他分区的持续写入拖住。`nInflight` 只统计本 Worker 的记录。
2. **时间包络。** 记录时间取 `max(LogAppendTime, 上一条的时间)`。broker 时钟回拨时窗口判断仍单调、可重放。
   代价:回拨期间去重条目不过期,内存暂时偏高。
3. **去重载入下界 = 检查点 `raw_ts` - 窗口。** 因为包络单调不降,未来任何记录都不会命中更早的条目。
4. **会话状态按批预取。** 一批内的缓存未命中合并成一次 `ANY($1)` 查询,不在热路径上逐条查 PG。
5. **快照的 PG 写入是异步的,Flush 等价物(drain)是同步的。** 每个 tick 最多停顿一次在途排空(十几毫秒),
   PG 事务期间 raw 继续处理。PG 故障时状态保留在内存并重试,代价只是崩溃后多重放一段。
6. **进程级 fail-fast,而不是分区级重启。** 分区级重启需要在已分配分区上重新 seek,
   franz-go 各版本在这一点上的语义有差异,先用最稳妥的方式。代价:一个分区放弃会让本实例的全部分区
   重启一次(约 10~20s 不可定序,期间 ingress 等 seq 会超时,客户端同 cmid
   重试后靠去重拿回原 seq)。静态成员保证重启后分区仍归属本实例。
   稳定后可改成分区级重启。

## 运维前置

- raw:64 分区,`message.timestamp.type=LogAppendTime`,`cleanup.policy=delete`,保留 ≥72h,`min.insync.replicas=2`。
- kafka-seq:分区数必须与 raw 相同(64),`min.insync.replicas=2`。**启动时会校验**(raw/seq 必须相等,
  配置了 `partition_count` 时还必须等于它),不一致直接拒绝启动,而不是等 produce 失败。
- 分区数**不允许在线变更**:它决定 conv→分区的映射,变更会产生重复 seq。完整约束与变更姿势见
  [`docs/seq.md`](../../docs/seq.md) 的「运维约束」。
- 为 `seq_ckpt` 的 raw_offset 设置告警:停滞时间超过 1 分钟、或与 raw 末尾的差超过保留期的一半。
- 监控:每分区的 raw consumer lag(同时作为 ingress 限流信号)、`Stats().SnapshotFailures`
  与距上次成功快照的时间、`Stats().Duplicates` 比例、`Stats().DedupEntries`、
  `Stats().Inflight`。
- raw 里记录的 header 契约:`sender`、`cmid`、`reply`;key = conv_id。ingress 必须写全。
- 去重窗口必须 ≥ 2×produce 交付超时(`DeliveryTimeout`,默认 30s → 下界 60s);
  `Config.setDefaults` 会校验并抬到这个下界。当前运行值 5 分钟,同时覆盖客户端
  3s / 15s / 60s 的重试,但客户端与 ingress 的 deadline **不在自动校验里**,
  改客户端重试策略时要同步确认窗口。

## 故障注入清单

| 场景 | 预期 |
|---|---|
| 在 "kafka-seq 已 ack、PG 未提交" 之间 kill -9 | 重启后重放,同一 raw offset 得到相同 (conv, seq);下游按 (conv_id, seq) 吸收重复 |
| 旧实例被 SIGSTOP 后恢复(僵尸) | 它的快照被 epoch 拒绝并退出;它已发出的记录与新 owner 重放结果一致 |
| PG 不可用 30s 后恢复 | 持续处理;恢复后快照追平;期间崩溃只多重放 |
| kafka-seq 某 broker 重启 / leader 切换 | 幂等 producer 内部重试;超过 30s 交付超时 → 放弃并重放 |
| rebalance(实例扩缩容) | revoke 回调内完成最终快照后才交出分区;新 owner Claim 后从检查点继续 |
| 客户端 A, B, A' 重发 | A' 命中去重,返回 A 的 seq,kafka-seq 中不出现 A' |
| 原消息未 ack 时重试到达 | 重试挂起,原消息 ack 后一并回复 |
| raw 被截断到检查点之前 | offset 连续性检查失败并告警,不静默继续 |
| 超过去重窗口的重发 | 作为新消息处理(由客户端"先查再发"的对账协议兜底) |

## 下游需要的约定

- store:`(conv_id, seq)` 唯一索引,`ON CONFLICT DO NOTHING`。`conv_msg` 没有
  `client_msg_id` 列,`(conv_id, sender, cmid)` 对账索引**尚未实现**。
- push:pusher 没有每会话 `last_pushed_seq` 状态;同会话有序由「批内按 conv 分组、
  组内串行」保证,重复推送由客户端按 `(conv, seq)` 去重。
- 重放产生的重复副本会出现在 kafka-seq 的同一分区内,值与第一份逐字节相同(`ts` 也是 raw 的时间包络)。

## 容量参数与上界

启动日志里有一行 `sequencer capacity`,列出决定单进程内存的最坏情况上界
(不是稳态占用):

| 日志字段 | 含义 | 上界公式 |
|---|---|---|
| `max_convs_per_partition` | 每个 Worker(每个分区)缓存的会话状态上限 | 分区数 × max_convs × ~96B |
| `conv_cache_ceiling_mb` | 上面那条的折算结果 | — |
| `queue_batches_per_partition` | 每分区的 poller→worker 队列批数 | 分区数 × queue_batches × 4MiB |
| `queue_max_bytes_per_partition` | 队列的字节上限(实际暂停阈值) | 默认 256MiB/分区 |
| `max_pending_entries_per_partition` | 待持久化条目硬上限 | 默认 200 万/分区,约 100B/条 |
| `raw_queue_ceiling_mb` | 按批数折算的队列上界(日志估算值) | — |
| `dedup_window` | 内存去重表窗口 | 条目数 ≈ 吞吐 × 窗口(约 74B/条) |
| `producer_buffer_mb` | kafka-seq producer 的字节缓冲上限 | 固定 512MiB |

默认值(64 分区 / `max_convs=1<<20` / `queue_batches=256` / `queue_max_bytes=256MiB`)
下,日志里的 `raw_queue_ceiling_mb` 约 64GB —— 它只按批数×4MiB 估算,是理论值;
实际 dispatch 会在 `queue_max_bytes` 处暂停,64 分区的队列实际上界约 16GiB。
待持久化状态另有 `max_pending_entries` 上限(64 分区约 12.8GB)。这些都
**远大于稳态**(队列通常几乎空、dirty 会话远少于 max_convs),不代表实际会占
这么多。真要接近这个量级,先调小这些值或拆实例,而不是加机器。

判断实际是否贴着上限,看 `linkx_sequencer_dedup_entries`、
`linkx_sequencer_inflight`、`linkx_sequencer_pending_entries` 与
`linkx_sequencer_backpressure_total`。
