# 定序(seq)设计

> 状态:已实施。适用版本:`migrations/0001`–`0017`。
> 读者:要改 `internal/sequencer/`、`internal/ingress/`、`internal/store/`、`internal/pusher/` 的人,以及负责部署/扩容的运维。
> **动 sequencer 之前必读本文;本文的「运维约束」是硬约束,不是建议。**

---

## 0. 为什么有这份文档

linkx 是从上一代实现(imx)重写来的,重写的**唯一核心动机是 seq 分配**。

上一代的方案是「ingress 预分配 + 应用层单写者」:

- ingress 在**校验之前**就从 PG 预分配一段 seq(如 1000 个),再校验成员、再 produce;
- 同一个 conv 必须落同一个 ingress 实例(按 conv_id 哈希),否则无法保证不重号;
- Redis 记 `conv:seq`,PG 记预分配水位,块用不完就跳号。

它的问题不是"不够快",而是**顺序天生是反的**:seq 必须在校验前分配(否则 ack 等不到号),
produce 又必须在 seq 之后 —— 于是"校验失败"会留下凌乱的分配状态,并且:

| 症状 | 根因 |
|---|---|
| 对不存在的 conv 也留下 `conv_seq` 行 | 分配发生在校验之前 |
| 建群后第一条消息发不出 | 分配成功但后续校验失败,负缓存放大窗口 |
| 并发加人/退群死锁 | 分配路径要读 `conv.last_seq` 并锁行(`FOR SHARE` 升级排他锁) |
| 客户端看到跳号、未读数虚高 | 块预分配,未用完的号永远空着 |
| 网关重试会阻塞同分片其它会话 | ack 必须等 seq 分配完成,重试语义无处安放 |
| 多实例必须靠应用层哈希保证"conv 单写者" | 单写者是约定,不是基础设施保证 |

当前版本的改法是**把 seq 分配从"应用层预分配的资源"换成"有序流上的确定性状态机"**:

1. ingress 只做「校验 → 写 raw」,**不分配 seq**;
2. seq 由 raw 分区的消费者(sequencer)在**按顺序处理记录时**分配;
3. 单写者不再靠应用层哈希,而是**Kafka 分区归属**;
4. 状态 = 内存状态机 + 周期快照(epoch 围栏),崩溃后从检查点重放,**重算出的 seq 与崩溃前逐条相同**。

代价从"分布式协调"转移到了三条不变量的维持上。这份文档就是那三条不变量和它们的守卫。

---

## 1. 三条不变量(违反任意一条,seq 就不成立)

| # | 不变量 | 由什么保证 | 违反了会怎样 |
|---|---|---|---|
| **I1** | 同一个 conv 的所有 raw 记录,永远由**同一个分区、同一个 worker** 按顺序处理 | 分区键 = `conv_id` + partitioner + **分区数不可变** | 两个 worker 同时发号 → **重复 seq**(消息身份冲突,下游按 `(conv,seq)` 去重会静默吞掉一条) |
| **I2** | 重放是确定性的:同一段 raw 记录,重放任意次得到同一组 seq | `process()` 是纯函数(不读墙钟、不用随机数)+ 时间包络单调 | 崩溃重放后 seq 与已发出的不一致 → 重复/丢失 |
| **I3** | seq 在会话内**连续无空洞** | 校验在写 raw 之前;畸形记录不占号;没有旁路写流 | 客户端"按 seq 补洞"假设被破坏,补拉永远补不完 |

> I3 是**对外契约**:`sdk.md` 的断线补拉逻辑明确依赖「同一 conv 内 seq 单调且无空洞」。
> 因此任何"往消息流里塞一条记录但不占 seq"或"占号但不写"的改动都是破坏契约。

---

## 2. 数据流

```
客户端 ──WS/TCP──> gateway
                     │ gRPC Send(uid 由网关填)
                     ▼
                  ingress.Service        ① 校验(Rules/ContentRules)
                     │                  ② 写 raw(key=conv_id)  ← 不分配 seq
                     │                  ③ 等 seq 回复(NATS,有超时)
                     ▼
                  raw topic(64 分区,LogAppendTime)
                     │ 消费组 linkx-sequencer,一个分区一个 Worker
                     ▼
                  sequencer.Worker（单 goroutine,分区内串行）
                     │ 去重(cmid)→ conv.last++ → emit kafka-seq(同分区号)→ ack
                     │                                          │
                     └────── NATS reply {seq,dup} ─────────────┘
                     ▼
                  kafka-seq topic(64 分区,与 raw 同号)
                     ├── store 消费组:落 conv_msg
                     └── pusher 消费组:查成员/在线 → 推送
```

关键点:

- **raw 的分区号 = kafka-seq 的分区号**(`kgo.ManualPartitioner`)。sequencer 不重新哈希,
  所以 `raw` 与 `kafka-seq` 的分区数必须一致,否则写进不存在的分区。
- **ack 语义**:`SendAck` 只在拿到 seq 后返回。produce 成功但回复丢失 = "状态未知",
  客户端必须用**同一个 cmid** 重发;sequencer 按 cmid 去重,返回原 seq。
  这是"网关不重试、客户端幂等重试"的由来,也是为什么 `handleSend` 在状态未知时要断开连接
  (继续处理后续帧会让客户端的 ack 顺序与实际 seq 顺序错位)。
- store 与 pusher 是**并行**的两个消费者:客户端可能先收到推送、后能查到历史。这是固有性质,
  不是 bug(见 README「推送可能早于落库」)。

---

## 3. 分配器怎么工作

### 3.1 内存状态(每个分区一份,单 goroutine,无需加锁)

| 字段 | 含义 |
|---|---|
| `convs map[string]*conv` | 会话 → `{last, dirty, inflight}`。`last` 是该 conv 已分配到的 seq |
| `dedup` | `(conv,sender,cmid)` 的 16B 摘要 → `{seq, ts, acked}`。窗口内去重 |
| `pending` | 原消息尚未 ack 时到来的重试,按 `(dedupKey, seq)` 挂起,ack 后统一回复 |
| `evtSeqs map[EventKey]int64` | **本批次**非用户记录的持久去重命中表(由 `prefetch` 一次查回,每批重建) |
| `eventNew []EventDedup` | 自上次快照以来新分配 seq 的非用户记录,随快照写入 `seq_evt_dedup` |
| `nextOff/nextTs` | 下一条 raw offset;时间包络(已见记录 ts 的最大值,**单调不降**) |
| `dirty/inflight` | 等快照的会话 / 正在被快照事务持久化的会话 |

### 3.2 一条 raw 记录的处理(`internal/sequencer/worker.go` 的 `process`)

1. 缺 `conv/sender/cmid` → 畸形:跳过,**不占 seq**,回 `invalid`(所以不产生空洞 —— I3);
2. 查**内存**去重(窗口内):
   - 命中且已 ack → 直接回原 seq(`dup=true`);
   - 命中但未 ack → 挂到 `pending[(key,seq)]`,等 ack 再回(不能提前回,原记录可能 produce 失败);
3. 若 `kind != ""`,再查**持久**去重(`evtSeqs`,由本批 `prefetch` 一次查回):
   命中 → 直接回原 seq。这一步专门覆盖「outbox 重投跨过了内存窗口」的场景;
4. 都未命中 → `conv.last++` 得到 seq → 写 dedup(未 ack)→ emit kafka-seq;
   非用户记录同时记入 `evtSeqs` 与 `eventNew`(随快照落 `seq_evt_dedup`);
5. produce 回调(`onAck`)→ 标 ack、回 seq、唤醒 `pending` 里的重试;
6. 批次末尾按 `nextTs - DedupWindow` 淘汰内存去重条目;持久去重按 `EventDedupRetain` 清理。

### 3.3 快照(检查点)

每 `SnapshotInterval`(默认 4s)一次:

```
trySnapshot:
  drain()                        # 等所有已 emit 的记录被 kafka-seq 确认(否则快照会越过未确认的消息)
  buildSnapshot()                # 取 nextOff/nextTs + 所有 dirty 会话 + 新增去重条目
  pg 事务(异步,PersistTimeout 默认 15s):
    1) AdvanceCheckpoint        # epoch CAS 围栏:旧 owner 返回 ErrFenced,整个事务回滚
    2) upsert conv_seq          # 含"分区归属"围栏,见 §4 I1
    3) INSERT seq_dedup_seg     # 内存去重条目分段持久化(end_offset 幂等)
    4) DELETE 过期去重段
    5) INSERT seq_evt_dedup     # 非用户记录的持久去重(ON CONFLICT DO NOTHING)
    6) DELETE 超过保留期的持久去重行
```

快照失败(PG 抖动)**不会停服务**:状态放回 `dirty`,下个 tick 重试,raw 继续处理;
代价只是崩溃时多回放一段。

### 3.4 恢复与重放

`Claim` 单语句 `epoch++` 并读出 `(raw_offset, raw_ts)`,然后:

1. `LoadDedupSegs(since = raw_ts - window)` 重建窗口内的去重表(只有 ack 过的条目会被快照);
2. 从 `raw_offset` 开始重放;遇到缓存未命中的会话时 `LoadConvSeq` 批量加载(`prefetch`);
3. 重放期间会**重新 emit** 崩溃前已 emit 过的记录 —— 但 seq 由"PG 的 conv_seq + raw 顺序"决定,
   是**同一个 seq**,所以 kafka-seq 里可能出现同 `(conv,seq)` 的两条记录;store 的主键
   `(conv_id, seq)` + `ON CONFLICT DO NOTHING` 吸收重复,pusher 端客户端按 seq 去重。

重放上限 = 上次成功快照到崩溃点之间的 raw 量 = `写入速率 × 快照间隔`(最坏再加一次快照失败的时间)。
这是选 4s 快照间隔的依据:**它兑换的是恢复时间,不是正确性**。

### 3.5 失败模式表

| 事件 | 处理 | 是否正确 |
|---|---|---|
| produce kafka-seq 失败 | 记 failErr,停止 emit 本批剩余,Worker 退出 → 放弃分区 | ✅ 重放后 seq 相同;继续跑才会产生"已写一半"的洞 |
| 快照 PG 抖动 | 状态回 `dirty`,下个 tick 重试 | ✅ 最多多重放一段 |
| 快照 epoch 失配(`ErrFenced`) | 放弃分区(说明已被新 owner 接管) | ✅ |
| **快照 conv_seq 冲突**(`ErrConvSeqConflict`,migration 0010) | 放弃分区、进程退出 | ✅ 宁可停,不产生第二套 seq |
| raw offset 不连续(被截断/重建 topic) | 立即 fatal | ✅ 是数据丢失级告警,不能静默跳过 |
| 畸形 raw 记录 | 跳过,不占 seq,回 invalid | ✅ 不产生空洞 |
| NATS 回复丢失 | 调用方超时;重发同 cmid → 内存/持久去重返回原 seq | ✅ |
| **outbox 事件跨窗口重投**(投递成功但标记 sent 失败) | 持久去重命中,回原 seq、不再 emit;relay 侧若 outbox 行已有 seq 则连 produce 都跳过 | ✅ 两层防御,见 §8 L4 |
| 持久去重查询失败(PG 抖动) | **降级**:记 Error + `EventDedupErrors` 计数,本批只靠内存窗口,不放弃分区 | ⚠️ 可用性优先;跨窗口重投可能重复,靠告警发现 |
| sequencer 全部不可用 | ingress produce 成功但等不到 seq → 超时;重试命中去重 | ✅ 但可用性依赖恢复 |

---

## 4. 三条不变量怎么被守

### I1:一个 conv 只落一个分区

| 守卫点 | 内容 |
|---|---|
| `internal/ingress/ingress.go` | raw producer 用 `StickyKeyPartitioner`,`Key = conv_id` |
| `kafkarun/runner.go` | kafka-seq 用 `ManualPartitioner`,分区号 = raw 分区号 |
| **启动校验** | `verifyPartitions`:raw 与 kafka-seq 分区数必须相等;配置了 `partition_count` 时还必须等于配置值。不一致**拒绝启动** |
| **`conv_seq.partition` 围栏** | 快照写 `conv_seq` 时带分区号;若该行曾被别的分区写过 → 该行不被更新 → 事务回滚 + `ErrConvSeqConflict` + 放弃分区 |
| `seq_ckpt` seed | `migrations/0002` 当前硬编码 `generate_series(0, 63)`;N≠64 时要同步改迁移重建 seed,否则分区号超出会报 "not seeded" |

### I2:重放确定性

- `process()` 不读墙钟、不用随机数;ts 用 `nextTs` 时间包络(单调不降),不用 `time.Now()`;
- 去重命中判定只依赖记录自身 ts(`now - v.ts <= window`),重放结果一致;
- 会话 seq 只由 `conv_seq`(PG)+ raw 顺序决定;
- 测试:`worker_test.go` 覆盖崩溃重放、僵尸围栏、快照失败重试、offset 缺口、
  事件跨窗口重投命中持久去重。

### I3:seq 无空洞

- 校验在写 raw 之前(`ingress.Service.Send`),被拒绝的消息根本不进 raw;
- sequencer 对畸形记录**不占号**;
- 没有其他写入者能直接写 kafka-seq(只有 sequencer 的 sink);
- 测试:畸形记录用例 + 客户端补拉契约见 `sdk.md`。

> **新功能准入规则**:任何要往会话流里写记录的功能(如 `card_update`、`conv_event`)
> 必须走 ingress → raw → sequencer,不允许直接 produce kafka-seq,也不允许"只推控制帧、不落流"
> 来替代状态更新(离线一致性会破)。这类记录占 seq 是设计的一部分,不是浪费。

---

## 5. 运维约束(硬约束)

| # | 约束 | 违反的后果 |
|---|---|---|
| O1 | `raw` 与 `kafka-seq` 的分区数**相同且固定** | 写不存在的分区 / 同一 conv 跨分区 → 重复 seq |
| O2 | `seq_ckpt` 的 seed 行数 = 分区数 | 未 seed 的分区无法 Claim,sequencer 拒绝启动该分区 |
| O3 | **不允许在线改分区数**。要改必须:停写 → 重建两个 topic → 重建/迁移 `seq_ckpt` 与 `conv_seq` → **清空 `seq_dedup_seg` 与 `seq_evt_dedup`** → 再启动 | 就地扩分会改变 conv→分区的映射,启动校验与 `conv_seq` 围栏都会拒绝;残留的事件去重键会让重投返回旧 seq 且不再 emit |
| O4 | raw 用 `message.timestamp.type=LogAppendTime` | ts 变成客户端/生产者墙钟,时间包络不再单调,去重窗口失真,撤回窗口判定偏移 |
| O5 | raw 保留期 ≥ 最长停机重放窗口(默认建议 ≥72h);`cleanup.policy=delete`、不 compact | 截断后 offset 不连续 → sequencer fatal(数据丢失) |
| O6 | kafka-seq:`acks=all`、`min.insync.replicas=2`、`unclean.leader.election=false` | 已回 ack 的 seq 记录丢失 → 空洞 |
| O7 | 三个消费者组必须不同(sequencer/store/pusher);sequencer 多实例时 `instance_id` 必须各自唯一 | 抢分区 / rebalance 风暴 |
| O8 | 一台机器上不要跑多个 sequencer 实例(静态成员 + 每实例 buffer);队列上限取「`queue_batches` × 4MB」与 `queue_max_bytes`(默认 256MiB/分区)的先到者,另有 `max_pending_entries`(默认 200 万/分区)待持久化硬上限 | OOM → 写路径停摆 |
| O9 | 生产建议在配置里显式写 `partition_count`(默认 64),与 `0002` seed 对齐 | 只校验 raw==seq,无法发现"两个 topic 一起被扩到 128" |
| O10 | `seq_evt_dedup` 的保留期(`sequencer.event_dedup_retain`,默认 7 天)必须大于 outbox 的重试/死信地平线。注意 `RelayConfig.Retain`(默认 24h)只清理**已投递**(`sent_ts>0`)或**已死信**(`dead_ts>0`)的行;未投递行走 `next_attempt_ts` 退避,不会被 24h 清掉 | 积压超过保留期的事件重投仍会拿到第二个 seq;用 outbox `attempts` / `dead_ts` 告警 |

**改分区数的正确姿势**(只有这一种):停写(网关摘流)→ 用新分区数重建 `raw` 与
`kafka-seq` → 重建 `seq_ckpt`(按新 N seed,`raw_offset=0`)→ 清空
`conv_seq` / `seq_dedup_seg` / **`seq_evt_dedup`** → 从空流重新累积。

`seq_evt_dedup` 必须一起清:它是全局哈希表(主键是 128 位事件键,没有分区列),
清理只按 `allocated_ts`。如果 `conv_seq` 已清零而事件去重键还在,重投会命中旧键、
返回旧 seq 且不再 emit,新时间线就会缺事件或 seq 错位。

历史消息在 `conv_msg` 里,不受影响;但**重启后 conv 的 seq 从 1 重新开始**,
与已有历史 seq 冲突 —— 因此生产上等价于"新集群 + 历史迁移",不要轻试。

---

## 6. 监控与告警(必须能回答的问题)

| 指标/日志 | 含义 | 告警建议 |
|---|---|---|
| `conv_seq` 推进停滞 / raw lag | sequencer 没在消费或 produce 卡住 | lag 持续 > 1 分钟 |
| `Worker.Stats().SnapshotFailures` | PG 快照失败 | 持续增长 |
| `Worker.Stats().DedupEntries` / `Inflight` | 去重表与在途量 | 明显偏离"窗口内消息量" |
| `Worker.Stats().EventDedupErrors` / `linkx_sequencer_event_dedup_errors_total` | 持久去重查询失败(已降级) | >0 即查 PG;持续增长说明跨窗口重投可能重复 |
| `linkx_sequencer_pending_entries` / `linkx_sequencer_backpressure_total` | 待持久化条目数 / 达到硬上限暂停消费 | pending 持续上升或 backpressure>0 查 PG 快照 |
| `linkx_sequencer_stage_seconds{stage=raw_age/emit_ack/reply}` | 定序各阶段耗时(raw 等待 / emit ack / 回复) | p99 异常先定位到具体阶段 |
| `seq reply timeout`(ingress `ErrReplyTimeout`) | NATS 丢失/sequencer 慢 | 有持续出现即查 |
| `ErrConvSeqConflict` / `ErrFenced` 日志 | 分区映射漂移 / 双 owner | **立即人工介入** |
| `partition mapping verified` 启动日志 | 启动校验通过(raw/seq/expected 三个数) | 发布后确认 |
| `linkx_outbox_attempts` / `linkx_outbox_dead_total` | relay 卡住(sequencer 不可用)/ 事件进死信 | attempts 持续增长;dead > 0 立即人工补投 |
| raw 分区数变化(infra 侧) | O1 被破坏 | 禁止的操作 |

---

## 7. 演练清单(e2e 必须覆盖)

1. **分区数不一致启动失败**:把 `kafka-seq` 建成 32 分区,sequencer 必须拒绝启动并给出可读错误;
2. **双 owner 不重号**:两个 sequencer 用不同 `instance_id` 抢同一分区,rebalance 后 seq 不重复、不倒退;
3. **崩溃重放一致**:kill -9 后重启,`conv_msg` 中同一 conv 的 seq 无重复、无空洞;
4. **快照失败恢复**:PG 短暂不可用期间继续写入,恢复后检查点追上,seq 连续;
5. **丢 NATS 回复**:客户端超时后用同 cmid 重发,拿回原 seq(store 只有一条);
6. **映射漂移**(手工构造):让同一 conv 出现在两个分区,确认 `ErrConvSeqConflict` → 进程退出,而不是静默重号;
7. **raw 截断**:删除 raw 的一段,sequencer 必须 fatal(offset gap),不能静默跳过;
8. **事件跨窗口重投**:事件拿到 seq 后手工把 outbox 行改回未投递
   (`sent_ts=0` **且 `seq=0`**)、等超过内存窗口再重启 relay,
   重投必须回原 seq、`conv_msg` 只有一条。只改 `sent_ts` 会走 `seq>0` 短路,
   覆盖不到持久去重;
9. **outbox 已有 seq**:把 outbox 行 `seq` 置为已分配的号、`sent_ts=0`,relay 应只补标记、不产生新的 kafka-seq 记录(防御性/手工恢复路径)。

---

## 8. 已知边界与后续工作

| 项 | 现状 | 计划 |
|---|---|---|
| 分区数漂移 | 启动校验(equal + `partition_count`)+ `conv_seq.partition` 围栏 + `seq_ckpt` seed 三道检测 | 保持;O3 写进部署基线 |
| partitioner 变更 | 代码发布风险,无法运行时检测(所有 producer 必须同版本) | 发布检查单:改 partitioner 等价于改分区数 |
| **L4:去重窗口 vs outbox 重试** | ①`seq_evt_dedup` 持久去重 —— `kind != ""` 的记录按 128 位键落 PG(保留 7 天),跨过内存窗口的重投命中后返回原 seq、不再 emit;②`conv_outbox.seq` 是**防御性/手工恢复路径**:正常路径下 `seq` 与 `sent_ts` 在同一条 UPDATE 写入,`sent_ts=0` 的行 `seq` 恒为 0,所以它不构成对「Send 成功 → MarkSent 失败」窗口的常态防御 | 残余窗口:①「Send 成功 → MarkSent 失败」只打 Warn,不增 `attempts`/`last_error`,当前只能靠日志告警;②重投发生在保留期之外;③PG 同时不可用。outbox `attempts` 告警只能覆盖投递失败(fail 路径) |
| relay 卡死 | 已修:ingress 等回复有 `ReplyTimeout`(默认 5s),relay 单条投递有 `DeliverTimeout`(默认 3s);传输失败记 `next_attempt_ts` 退避并继续后续记录,只有关停/取消时停止 | 保持;`attempts`、`next_attempt_ts`、`dead_ts` 进监控 |
| 单实例吞吐 | 每个分区一个 goroutine,分区内串行;吞吐 = 分区数 × 单 worker 速率(实测 ~2.6M 记录/s/核 的纯计算,瓶颈在 produce) | 需要更高吞吐时加分区数(见 O3,不能在线加) |
| 内存 | `MaxConvs` 软上限 + 队列按批数(默认 256)与字节(`queue_max_bytes`,默认 256MiB/分区)双限流 + 待持久化 `max_pending_entries`(默认 200 万/分区) | 按 O8 估容量;`max_memory_mb` 可做启动时上界校验 |

---

## 9. 代码索引

| 文件 | 内容 |
|---|---|
| `internal/sequencer/worker.go` | 单分区状态机:去重、分配、快照、恢复、淘汰 |
| `internal/sequencer/dedup.go` | 去重表(`sha256(conv,sender,cmid)` 前 16B + ts 窗口) |
| `internal/sequencer/types.go` | 接口(`Store/Sink/Replier`)、`Snapshot`/`Claim`、`ErrFenced`/`ErrConvSeqConflict` |
| `internal/sequencer/adapter/kafkarun/runner.go` | 分区归属、offset 调整、启动分区校验、produce 适配 |
| `internal/sequencer/adapter/pgstore/store.go` | `Claim`(epoch CAS)、快照事务(`conv_seq` 分区围栏)、去重段、事件持久去重 |
| `internal/sequencer/adapter/natsreply/reply.go` | seq 回复的 NATS 编码 |
| `internal/ingress/ingress.go` | 写 raw、等 seq(`ReplyTimeout`)、waiter 派发 |
| `migrations/0001_init.sql` | `seq_ckpt` / `conv_seq` / `seq_dedup_seg` |
| `migrations/0002_seed_partitions.sql` | `seq_ckpt` 的 64 行 seed |
| `migrations/0010_conv_seq_partition.sql` | `conv_seq.partition`(双 writer 检测) |
| `migrations/0011_seq_evt_dedup.sql` | `seq_evt_dedup`(非用户记录的持久去重) |
| `migrations/0012_outbox_seq.sql` | `conv_outbox.seq`(重投跳过重复 produce) |
