# sequencer 交接文档

写给下一个接手这个模块的人。README 讲的是"不变量在哪一行",这里讲的是
"这东西为什么长这样、哪几处会咬人、现在到哪一步了"。

最后更新:2026-12-03(代码基线 HEAD `74519dd`)

---

## 1. 它解决什么问题

IM 的消息需要在一个会话内严格有序。做法是把排序这件事从入口剥离出来:

```
ingress ──raw topic──> sequencer ──kafka-seq──> store / push
   │                       │
   └── 写 raw 后阻塞等 seq ─┘  (NATS 回复;ReplyTimeout 默认 5s)
```

- ingress 把消息写进 raw(64 分区,key = conv_id),然后**同步等** NATS 回复
  seq(最长 `ReplyTimeout`,默认 5s)。网关拿到 seq 才回 `SendAck`;等不到时
  按「可能已写」返回 TIMEOUT 并断连,客户端用同一个 cmid 重发,靠去重拿回
  原 seq。NATS 只是加速通道,丢了不影响正确性,但会影响延迟与 ack 语义。
- sequencer 按分区单线程消费,给每条消息分配会话内递增的 `seq`,
  去重后写入 kafka-seq。
- store / push 消费 kafka-seq,按 `(conv_id, seq)` 幂等落库、按 seq 顺序推送。

**核心承诺**:同一个 `(conv_id, sender, client_msg_id)` 在去重窗口内只会拿到
一个 seq;崩溃重放不会产生第二个 seq,也不会跳号。

---

## 2. 三十分钟上手路径

按这个顺序读,不要从 `worker.go` 第一行开始:

1. `types.go`(约 167 行)—— 全部接口和数据结构。重点看 `Sink` / `Store` / `Replier`
   三个接口,它们把 Kafka / PG / NATS 全部隔离在核心逻辑之外。
2. `worker.go` 的 `Run` → `handleBatch` → `process`(约 150 行)—— 主循环。
   读的时候只关心一个问题:**这条记录从进来到写出去,改了哪些状态**。
3. `README.md` 的"不变量与代码位置"表 —— 13 条,每条都能对上代码。
4. `worker_test.go` 的 `TestReplayAfterCrashIsDeterministic` —— 这个测试就是
   整个模块的存在理由,先看它断言了什么。
5. `adapter/kafkarun/runner.go` 顶部的包注释 —— 分区归属的时序,以及为什么
   `Claim` 要做成惰性的。

`dedup.go` 可以最后看,它是纯数据结构。

---

## 3. 心智模型

### 三份状态

| 位置 | 内容 | 谁写 |
|---|---|---|
| Worker 内存 | `convs`(会话 last_seq)、`dedup`(窗口内 cmid→seq)、`dirty`/`dedupNew`(未持久化) | Run goroutine(dedup 另受 mu 保护) |
| PostgreSQL | `seq_ckpt`(检查点+epoch)、`conv_seq`、`seq_dedup_seg` | 快照事务 |
| kafka-seq | 已产出的记录 | producer |

内存是权威,PG 是它的周期快照,检查点保证"快照之前的输出已全部落盘"。

### 三个保证(所有设计都围绕它们)

1. **输出只依赖 raw 记录。** `process` 不读墙钟、不用随机数,时间取
   `max(记录 ts, 上一条的 ts)` 的单调包络。所以重放同一条记录必然得到同一个
   `(conv, seq, ts)`。
2. **快照前 drain。** `trySnapshot` 先等所有在途 produce 回调完成,再构建快照。
   否则检查点会越过尚未落盘的记录,崩溃后丢数据。
3. **epoch 栅栏。** `Claim` 原子地 `epoch++`;快照事务第一条语句带
   `WHERE epoch = $2`,0 行受影响就返回 `ErrFenced`。被暂停后恢复的僵尸实例
   写不进任何东西。

这三条只要有一条破,整个正确性论证就塌了。改代码前先确认没碰到它们。

---

## 4. 一个分区的一生

```
        Claim(epoch++)
             │
      loadDedup(从 PG 段恢复去重表)
             │
   ┌─────────▼──────────┐
   │  Run: select 循环   │◄──── poller 投递批次(通道容量 QueueBatches)
   │                    │
   │  batch  → process  │      每条:去重 → 分配 seq → Emit
   │  tick(4s)→ snapshot│      drain → buildSnapshot → 异步写 PG
   └─────────┬──────────┘
             │
    revoke / lost / fatal
             │
    shutdown(尽力最终快照) → 退出
```

失败路径的三种结局,必须分清:

| 事件 | Worker 行为 | 检查点 | 后续 |
|---|---|---|---|
| PG 快照失败(抖动) | 状态回滚成 dirty,下个 tick 重试,raw 继续处理 | 不前进 | 崩溃只是多重放一段 |
| produce 失败 | 立即停止本批,返回错误 | 不前进 | `Runner.fatal` → 默认 panic → 重启 |
| `ErrFenced` | 立即返回,不做最终快照 | 由新 owner 接管 | 本实例放弃该分区 |
| ctx 取消(revoke) | 停止收割队列,做最终快照 | 前进到最后处理的 offset | 新 owner 从检查点继续 |

---

## 5. 五条容易被踩的规则

按"被咬的概率"排序。每一条都是踩过或差点踩到的。

### 5.1 `pending` 必须按 `(key, seq)` 索引

`pending` 存的是"原消息还没 ack 时到达的重试",等 ack 后一并回复。

**不能用 dedupKey 单键**。同一个 cmid 在窗口过期后会被当作新消息、拿到新 seq,
并覆盖 dedup 表里同 key 的条目。此时旧 seq 的 produce 回调如果后到,只按 key
取等待者就会把新记录的重试回复成旧 seq。

线上被 `DedupWindow(5m) >> DeliveryTimeout(30s)` 掩盖,测试用 1s 窗口后
50 轮复现约 20%。`markAcked` 有 `v.seq == seq` 保护,`pending` 当初没有。

→ `worker.go` 的 `pendingKey` 类型 + `TestPendingReplyWaitsForOriginalAck`。

### 5.2 `DedupWindow` 必须 ≥ 2×`DeliveryTimeout`

未 ack 的去重条目一旦被 `evict`,后续 ack 到达时 `markAcked` 找不到条目,
同一 cmid 的重试会拿到第二个 seq。`Config.setDefaults` 现在会强制抬升并打 Warn。

如果调大了 `kgo.RecordDeliveryTimeout`,必须同步调大 `DeliveryTimeout`,
否则这条约束就失效了(默认值从 `seq.DefaultDeliveryTimeout` 来,两边同源)。

### 5.3 只有"干净且已持久化"的会话才能被淘汰

`evictConvs` 的条件是 `!dirty && !inflight`。这是缓存未命中时敢直接读 PG 的
唯一理由:**PG 里的值一定是最新的**。如果为了省内存放宽这个条件,
被淘汰会话的 last_seq 就会回退,重放后产生重复 seq。

`MaxConvs` 是软上限:单次最多扫 8192 个候选,大量会话同时 dirty 时会短暂超出。

### 5.4 `Run` 的 select 有随机性

`ctx.Done()` 和 `w.in` 同时就绪时,select 随机选。所以:

- ctx 取消后必须在 batch 分支入口再查一次 `ctx.Err()`,否则 worker 会继续
  一批批消费积压队列,revoke 回调可能拖过 rebalance 超时。
- `dispatch` 在往 channel 写之前要先探一次 `h.done`,否则可能把批次写进一个
  没人消费的 channel,并据此把分区 pause 掉(而 `resumeLoop` 永远等不到队列排空)。

这两处都是"概率性 bug",单次测试看不出来。改动它们时至少跑 `-count=20`。

### 5.5 `convert` 是零拷贝的

`o.Body = rec.Value` 直接引用 franz-go 的 fetch 响应缓冲区。一个批次共享一份
buffer(上限 `FetchMaxPartitionBytes` = 4MB),只要批次里还有一条记录被引用,
整个 buffer 都不会回收。

`QueueBatches` 决定最多积压多少批(默认 256),但实际还受
`QueueMaxBytes` 约束(默认 256MiB/分区):队列上限取「批数 × 4MB」与字节上限
的先到者,此外 `MaxPendingEntries`(默认 200 万/分区)是待持久化状态的硬上限。
要调大之前先按这三个上界一起算。

---

## 6. 改代码的检查清单

- [ ] 新增了副作用点(写 Kafka / 发 NATS)?它会不会破坏 `process` 的纯函数性?
- [ ] 新增了状态字段?快照、重放、淘汰三条路径都覆盖了吗?
- [ ] 动了 `Run` 的 select?ctx 取消后的行为重新推一遍。
- [ ] 动了 dedup?`-race -count=20` 跑过没有?
- [ ] 改了 `Snapshot` 的字段?`pgstore` 的 SQL 和 `migrations/` 一起改。
- [ ] 改了 `Claim`/`Snapshot` 的语义?`TestZombieIsFenced` 和
      `TestReplayAfterCrashIsDeterministic` 必须仍然通过。

---

## 7. 运维手册

### 前置条件

- raw:64 分区,`message.timestamp.type=LogAppendTime`,`cleanup.policy=delete`,
  保留 ≥72h,`min.insync.replicas=2`。
- kafka-seq:分区数必须与 raw 相同(64),`min.insync.replicas=2`。
  启动时 `verifyPartitions` 会校验 raw / kafka-seq / 配置的 `partition_count`
  三者一致,不一致直接拒绝启动,不会等到 produce 才失败。
- PG:四张表(`seq_ckpt` / `conv_seq` / `seq_dedup_seg` / `seq_evt_dedup`)
  + 64 行 seed。见 `migrations/`。

### 必看告警

| 指标 | 阈值 | 含义 |
|---|---|---|
| `seq_ckpt.raw_offset` 停滞 | > 1 分钟 | 分区卡住,查 worker 是否已 fatal |
| 检查点与 raw 末尾的差 | > 保留期一半 | 快照长期失败,重启会丢数据 |
| `Stats().SnapshotFailures` | 持续增长 | PG 不可用或慢查询 |
| `Stats().Duplicates` 比例 | 异常升高 | 客户端重试风暴,或 ingress 重复投递 |
| `Stats().DedupEntries` | 远超窗口内消息量 | 时间包络异常(broker 时钟大幅回拨) |
| `Stats().Inflight` | 长期不降 | kafka-seq 不可用,produce 卡住 |

### 症状 → 排查顺序

- **客户端拿不到 seq**:ingress 是同步等 NATS 回复的;先看 reply 超时计数与
  NATS 连接状态。NATS 只是加速通道,丢了不影响正确性,但表现为 ack 超时、
  客户端用同 cmid 重发后命中去重拿回原 seq。
- **seq 出现跳号**:检查 `handleBatch` 的 offset 连续性是否报过错
  (`raw offset gap`),那是 raw 被截断或 topic 重建的信号,属于数据丢失级。
- **同一 cmid 两个 seq**:先查 `DedupWindow` 与 `DeliveryTimeout` 的关系
  (5.2),再查客户端重试间隔是否超过窗口。
- **分区永久不消费**:查是否有 worker fatal 后进程没退出。默认配置下不会
  (会 panic),但有人设置了自定义 `OnFatal` 就可能。

---

## 8. 验证边界:什么测过,什么没测

### 测过的

- `go test -race -count=20 ./internal/sequencer/` 稳定通过,20+ 个用例覆盖:
  确定性重放、僵尸栅栏、produce 失败、去重窗口与时间包络、offset 空洞、
  畸形记录、去重段编解码、pending 挂起回复、快照失败重试、会话淘汰、
  跨重启去重恢复、取消后丢弃积压批次、窗口下界抬升。
- `migrations/` 在 postgres:17-alpine 上实测:建表、seed,以及 pgstore 的
  `Claim` / `LoadConvSeq` / `Snapshot` / `LoadDedupSegs` / epoch 栅栏 /
  幂等重试 / prune / 未 seed 分区报错。
- `TestProduceFailureStopsRemainingBatch` 和 `TestCancelDropsQueuedBatches`
  做过反向验证(临时去掉修复,确认会失败),不是假绿。

### 测过的(集成环境)

- **多实例扩缩容与分区交接**:`e2e/ -rebalance`(18 条断言)在真实 Kafka 上验证
  扩容/缩容、`kill -9` 后的分区交接与交接窗口零丢失;`e2e/ -multi` 覆盖网关侧的
  `kill -9` 与重连。也就是说 `AdjustFetchOffsetsFn` / `OnPartitionsAssigned` /
  `OnPartitionsLost` 的调用顺序不再只是编译级验证。
- 升级 franz-go 时仍要重新核对 `consumer_group.go` 里的
  `setupAssignedAndHeartbeat` / `fetchOffsets`——e2e 只覆盖当前版本的行为。

### 没测的(接手后优先补)

- PG 慢查询或长时间不可用时的行为(只做了 fake 层与短时 `kill -9` 的失败注入)。
- 长时间网络分区/反复 rebalance 的稳定性(现有套件是单轮扩缩容)。

---

## 9. 待办

按优先级:

1. ~~**`cmd/sequencer` 不存在。**~~ → **已完成**:可执行入口在 `cmd/sequencer`,
   装配在 `internal/wire/seqrun`,`Runner.Close` 已按「先 stop worker、再关
   consumer、最后关 producer」实现;形态 B 的 e2e 已跑通。
2. **`conv_seq` 没有归档策略。** 会话无限增长,只能在下游确认会话终止后清理。
   需要业务侧给规则。
3. **分区级重启。** 当前是进程级 fail-fast(一个分区放弃 → 整个进程重启)。
   README 第 6 条记录了取舍,稳定后可以改成只重启受影响的分区,代价是要在
   已分配分区上重新 seek,franz-go 各版本语义有差异。
4. **`natsreply` 吞掉 Publish 错误。** NATS 是尽力而为,但至少应该有个计数,
   否则"客户端一直超时"查不到是 NATS 断了还是别的原因。

---

## 10. 术语

| 词 | 含义 |
|---|---|
| raw | 入口 topic,`key = conv_id`,64 分区 |
| kafka-seq | 出口 topic,分区号与 raw 一一对应,记录头带 seq/ts/raw_off |
| conv | 会话 ID,seq 的作用域 |
| cmid | `client_msg_id`,客户端生成的幂等键 |
| 时间包络 | `max(本条 ts, 之前所有条目的 ts)`,单调不降,抵抗 broker 时钟回拨 |
| 快照 | 把内存状态写成 PG 的一笔事务,同时推进检查点 |
| drain | 等所有在途 produce 回调完成 |
| fence | epoch 不匹配导致快照被拒,僵尸实例的退出机制 |
| 段(segment) | 一次快照产生的去重条目块,32 字节定长编码 |

---

## 11. 变更历史

`git log --oneline`。本模块 2026-11-14 做过一轮 review 修复,八个 commit
的动机都写在 commit message 里。其中 `pending` 键那条是新发现的缺陷,
不是 review 列表里的。
