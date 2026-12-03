# linkx 全项目代码 Review(2026-11)

> 状态:**历史快照(2026-11),不再随代码更新**。一次性审查报告,未修改任何业务代码;
> 报告中的问题已在 2026-12 全部处理,完成情况见
> [docs/handover-2026-12.md](handover-2026-12.md)。
> 审查日期:2026-11-29;复核修订:2026-11-30(依据独立复核结论修正,修订清单见附录 C;复核报告见 [docs/review-2026-11-verification.md](review-2026-11-verification.md))。
> 基线:HEAD `0a120fe`(审查与复核同一基线;复核时工作区另有未提交的 TransferOwner 功能改动,与本报告结论无关)。
> 范围:`internal/`(22 个直接含 Go 文件的包、23 个目录)、`cmd/`(9 个进程)、`proto/`、`migrations/`、构建与 CI;排除 `sdk/`。
> 读者:准备上生产 / 做容量规划的维护者,以及接手修复的人。
> 关联:[docs/review-2026-11-issues.md](review-2026-11-issues.md) —— 按模块拆分的可认领 issue 清单。

标注约定:**已确认** = 读码确认或工具复现;**待确认** = 依赖运行时/外部配置,需实测;**文档已承认** = README「已知限制」已列;**复核修正** = 2026-11-30 复核后调整了结论或严重度。

---

## 0. 审查方法与验证边界

| 项 | 内容 |
|---|---|
| 规模 | 约 5.3 万行 Go(`internal/`+`cmd/`+`proto/`,含测试;全仓含 `e2e/`+`sdk/` 约 5.9 万行)、86 个测试文件 / 1.8 万行测试 |
| 方式 | 5 路并行静态审查(sequencer / gateway+clients+presence / ingress+conv+read+history / store+pusher+archive+media / 整体架构),主审对全部 P1 逐条读码复核 |
| 工具验证 | `go build ./...` 通过;`go vet ./...` 通过;`go test -race ./...` 47 个包中 33 个有测试的包全部 ok、14 个无测试文件(依赖 PG/Redis/MinIO 的集成测试按约定 skip);gateway benchmark 4 项通过 |
| 未做 | 真实 PG/Redis/Kafka 故障注入、多实例 rebalance 实验、端到端压测、pprof |
| 关于 OCR | 工作区只有 3 个未跟踪文件(`.agents/`、`skills-lock.json`、`e2e/gateway-authbridge.json`),没有实质变更。diff 式审查对"整仓库架构/并发/性能"没有有效输入,因此走直接代码审查 + 证据核对 |

**验证边界**:本报告所有"慢网络/黑洞网关/多实例竞态"类结论来自代码路径推演,未做故障注入;涉及 franz-go 行为的结论来自阅读 v1.22.3 源码,未在真实 Kafka 上做 rebalance 实验。复核阶段补读了 franz-go 组管理与 poll 解耦路径,修正了 §3.2.3 关于 `RebalanceTimeout` 的替代说法(见附录 C)。

---

## 1. 结论速览

### 1) 架构是否合理?—— 核心链路合理且成熟,外围工程化偏弱

数据流单向清晰、边界由 `internal/` 编译期强制、契约包(`deliver`/`kafkawire`/`seqmsg`)切断反向依赖;三条核心不变量(校验先于写 raw、`conv` 单写者、outbox 与状态同事务)在代码里成立。问题不在核心设计,而在:

- **可发布性**:外部 `gwx` 用本地 replace、迁移无版本治理;
- **生产默认值**:网关 TLS 可缺省、服务间全明文、无连接配额/空闲超时;
- **收敛不完整**:配置默认值仍有三份、进程骨架只有 3/9 个 cmd 使用。

### 2) 并发代码是否安全?—— 写路径基本正确,但有 3 个真实 P1 缺陷,其中 2 个会造成静默停摆或 OOM

`-race` 全绿;sequencer worker 的 `mu/cond/pending` 组合自洽;gateway 每连接 2 goroutine + 写队列串行化无竞态。但:

- kafkarun 的 pause 状态跨 rebalance 残留,导致分区**静默停摆**(P1);
- pusher 的推送阶段不受任何预算约束,慢网关会让实例长时间不 poll、处理与提交停滞(P1);
- sequencer 快照持续失败时内存无界增长,可 OOM(P1);
- gateway 没有服务端空闲超时(P2;**复核修正**:「半开连接永久驻留」不成立,内核 keepalive 与写超时兜底,仅回收变慢)。

### 3) 性能瓶颈?—— 瓶颈是设计性的且文档基本承认,但有几个未承认的硬伤

上行链路是同步的:每条消息 1–2 次 PG 点查 + `ProduceSync` + 等 seq,单连接吞吐约 **100–200 msg/s**;pusher 单分区串行,文档实测万人群 **8.9ms/条**(其自述总成本 10–15ms/条,约合 65–100 msg/s/实例),扩分区无效;archive 单 conv-month 全量入内存有 OOM 风险;`ListDialogs` 的成员计数在万人群下是 O(成员数) 回表。另外全项目只有 proto 编解码基准,**没有端到端压测基线**。

---

## 2. 架构合理性

### 2.1 成立的设计

1. **不变量被基础设施强制,而不是靠约定**:`Claim` 的 epoch 栅栏 + `conv_seq.partition` 围栏 + 启动时校验 raw/seq 分区数,把「一个 conv 只有一个 seq 写者」变成数据库能拦的约束 —— [pgstore/store.go](../internal/sequencer/adapter/pgstore/store.go)、[kafkarun/runner.go](../internal/sequencer/adapter/kafkarun/runner.go)。
2. **失败语义二分**:业务拒绝 vs 系统故障、`Invalid` vs 可重试、拒绝早于副作用 —— [ingress/service.go](../internal/ingress/service.go)、[docs/style.md](style.md)。
3. **装配收敛**:`wire.EntrySettings` / `NewEntry` / `NewStoreConsumer` / `NewPusher` / `seqrun` 让形态 A/B 的服务实现与指标定义只有一份,不是两份拷贝。
4. **关停顺序被当一等公民**:`app.Group` 记账、`GracefulStop` 超时兜底、sequencer 最终快照在 cancel 之前、cold-http 必须在 `WaitRest` 前 —— [app/group.go](../internal/app/group.go)、[wire/entry.go](../internal/wire/entry.go)。
5. **文档与注释质量远超同类项目**:取舍、踩过的坑、为什么不做,都写在代码旁边。这直接决定后续可维护性。
6. **配置的安全方向正确**:鉴权/校验默认开、admin token fail-closed、pusher 缺 Redis 拒启、archive 默认关、JSON 未知字段拒绝。

### 2.2 架构问题

| 严重度 | 位置 | 问题 | 建议 |
|---|---|---|---|
| **P1** | [go.mod](../go.mod)、[.github/workflows/ci.yml](../.github/workflows/ci.yml) | **发布不可复现**:`replace github.com/plsenp/gwx => ../gwx` 且 require 是 `v0.0.0-00010101000000` 伪版本;CI 只检出兄弟仓库默认分支、不锁 SHA;gwx 无 tag。干净 clone 不可构建,发版时 gwx 任意提交都会静默改变 linkx 行为 | gwx 打 tag、go.mod 换真实版本、CI 锁 SHA(或 vendor);release 流程写明 |
| **P1** | [migrations/](../migrations/) | **迁移无版本治理**:12 个手写 SQL(缺 0005)、无 `schema_migrations`、无 runner,靠 `for f in migrations/*.sql \| psql`;0007 的 `ALTER TABLE ... RENAME` 不可重跑,重跑撞主键失败;破坏性 DDL 无审计 | 引入 goose/atlas 或最小版本表 + runner;PR CI 加「空库全链迁移」断言 |
| **P1** | [cmd/gateway/main.go](../cmd/gateway/main.go)、[internal/clients/](../internal/clients/) | **安全默认**:网关不配 TLS 只 WARN 继续明文;服务间 gRPC 一律 `insecure`;media 无 TLS;caller 共享令牌明文过网(README 自认不支持 mTLS) | 生产 profile 强制 TLS;服务间 mTLS 排期;media 只允许在 TLS 代理后 |
| **P1** | [cmd/archiver/main.go](../cmd/archiver/main.go) | **进程骨架只收敛一半**:`app.Group`/`NotifySignals` 只有 3/9 个 cmd 使用;archiver 在 SIGTERM 时把 `ctx.Err()` 无过滤塞进 `fail`,**正常关停大概率 `os.Exit(1)`**;`-mode=foo` 不校验,静默退出 0 | 统一 `app.Run` 骨架并集中归一 shutdown 错误;校验 `-mode` |
| P2 | [internal/wire/entry.go](../internal/wire/entry.go) | `wire.Entry` 同时是构造器、serve 门面(6 个 Serve/Close)和内部状态导出器;关停顺序已由 `wire.ShutdownEntry` 单点实现并有单测,真正重复的是 core/ingress 各自的 `g.Go` 子系统注册样板(core 7 个 vs ingress 4 个,4 项重叠) | Entry 提供 `Run/Shutdown` 或返回子系统清单,cmd 只做形态差异 |
| P2 | [internal/clients/](../internal/clients/) | **依赖倒挂**:client 包反向 import 服务端包拿接口/错误类型;`media` 二进制经 authclient 链入 11 个 gwx 包(实测 `go list -deps`) | 契约下沉到中立包(参照 `deliver`) |
| P2 | `cmd/*/main.go` | 配置默认值重复:pusher 调参三处、消费组名三处、Redis 结构三份、archiver 另建 ObjectStore;改一处漏一处即形态 A/B 分叉 | 各进程 settings 单一来源 + 跨进程一致性自检 |
| P2 | [docs/observability.md](observability.md)、`internal/obs` | trace 只到 gRPC 拦截器,业务代码零 span,Kafka/NATS 异步链路未接 `traceparent`(原语已就绪);无 consumer lag / outbox 积压指标;sequencer 的 `_total` 计数器在 rebalance 后归零 | 接异步 trace + lag/积压 gauge;计数器改进程级累加器 |
| P2 | [README.md](../README.md)、[HANDOVER.md](../HANDOVER.md) | **文档漂移**:已知限制仍写「conv_msg 未分区/未归档、pusher 不缓存成员、ConvService 无鉴权」(均已实现);docs 版本停在 0012;e2e 已在每日 CI 而文档说未进 CI | 文档版本/模块表纳入 CI 断言 |

---

## 3. 并发安全

### 3.1 已验证成立

- **sequencer worker 的并发原语自洽**:`dedup`/`pending`/`nInflight`/`failErr` 全由 `mu` 保护;所有 `cond.Broadcast` 持锁,`drain` 用 `context.AfterFunc` 先取锁再 Broadcast,循环内重查 `nInflight`/`ctx.Err()`,不存在丢失唤醒;`Emit` 在锁外调用使得 kgo 同步回调可安全重入 `mu`;`persistDone` cap=1 与「同时只有一个在途快照」一致;**未发现死锁或丢失唤醒**。
- **gateway 写路径**:每连接 2 goroutine(读循环就地 `OnFrame` + 独立写循环),写队列单消费者串行化、`Put` 永不阻塞;Registry 16 分片锁、关闭与并发推送由 `IsClosed → Write` 兜底,无 double-close / use-after-close。
- **ingress 的 seq 等待通道**:单通配订阅 + `waiters` map、先注册后 produce、唯一自增 ID、buffered chan、defer 清理、迟到回复丢弃,无串消息 / 泄漏。
- **成员缓存失效模型**:依赖「同 conv 落同分区、单 pusher 实例串行处理」,事件驱动失效 + TTL 兜底;锁外查库 + 双检,零拷贝返回。
- **围栏顺序**:`Claim` 的 epoch++ 与快照事务首条 `AdvanceCheckpoint ... AND epoch=$` 争同一行锁而串行化;`stop()` 阻塞到 worker 退出才放行 revoke,新 owner 的 Claim 不会与旧 owner 的最终快照交错。

### 3.2 P1 缺陷

#### 3.2.1 kafkarun 的 pause 状态跨 rebalance 残留 → 分区静默停摆(已确认)

- **位置**:[kafkarun/runner.go:450-473](../internal/sequencer/adapter/kafkarun/runner.go)、[runner.go:381-400](../internal/sequencer/adapter/kafkarun/runner.go)。
- **机制**:`dispatch` 在队列 >3/4 时 `PauseFetchPartitions`;`stop()` 摘 handle + cancel + 等 done,**从不 Resume**;`resumeLoop` 只遍历 `r.hs`。franz-go v1.22.3 明确 *"Paused partitions persist until resumed"*(`consumer.go:766-787`),pause 集合挂在 consumer 上、只有 Pause/Resume 四个函数会改它,`consumer_group.go` 全文不触碰 → assign/revoke 不清除(已核对 kgo 源码与 `TestPauseIssue489`)。
- **交错**:队列超阈值 → 暂停 P → 恰逢 revoke → 下次 rebalance 把 P 分回本实例 → 新 worker 的 `paused=false`,但 kgo 不再 fetch P → **无批次、无错误、无 fatal,分区静默停摆**,只有 raw lag 上涨;ingress 的 seq 等待超时。**触发面比上述更宽**:linkx 未开 `BlockRebalanceOnPoll`,revoke 回调可与 poll 循环并发,`dispatch` 可能在 `stop()` 摘掉 handle 之后才执行 Pause,于是「队列未达 75% 的 revoke」也可能留下暂停。
- **修复**:`stop()` 无条件恢复该分区;或把 pause 状态从 handle 提升到 Runner 并在重建时复位。

#### 3.2.2 gateway 无服务端空闲超时,死连接回收变慢(P2;复核修正)

- **位置**:[gateway/server.go:179-192](../internal/gateway/server.go)、[gateway/handler.go:279-281](../internal/gateway/handler.go)。
- **机制**:`transportOptions` 只设置 ConnUpgrade 与 TLS,未设 `std.WithIdleTimeout`(gwx 该选项默认 0=不设);`gateway.Config` 也没有该字段。Ping 只是被动回 Pong,没有服务端心跳判定或 LastActive 巡检。
- **影响(复核修正)**:客户端进程被杀时内核会发 FIN/RST,读循环立刻 EOF;NAT 黑洞依赖 TCP keepalive 兜底——Go `net.Listen` 的 accept 连接默认开启 keepalive(`SO_KEEPALIVE` + `TCP_KEEPIDLE=15s`),最迟数分钟被内核判死;推送侧 gwx std 默认 10s 写超时也会在写失败时关连接。因此「连接永久驻留」只在「L4 代理替后端保活 TCP 且自身无 idle 超时」的部署前提下成立。真正的问题是回收窗口偏长(分钟级)且不可配置、关停原因不可观测,fd/goroutine/presence field 在窗口内持续占用。README 已知限制未列此条。
- **修复**:`WithIdleTimeout(90~120s)` + 显式 TCP keepalive,或按 LastActive 巡检 Kick;若生产依赖 L4 保活,需在部署文档写明该前提。

#### 3.2.3 pusher 的推送阶段不受预算约束(已确认;复核修正 franz-go 论证)

- **位置**:[pusher/consumer.go:133-161](../internal/pusher/consumer.go)、[pusher/pusher.go:512-538](../internal/pusher/pusher.go)。
- **机制**:`deliverWithBudget` 只对「路由错误」计时;`pushAll` 对每个网关**同步等待** `PushTimeout`(默认 3s)且失败只计数不返回 error。一个 fetch 若有数百条记录、某网关进入黑洞,单实例可连续数分钟不 `PollFetches`,期间不提交 offset、不消费后续批次。
- **放大(复核修正)**:代码/文档多处把 `max.poll.interval` 当安全边界,但 **franz-go v1.22.3 没有该配置**;更要紧的是它**也不会因为长时间不 poll 把成员踢出组**——组管理与心跳在独立 goroutine,poll 与组管理解耦。`RebalanceTimeout`(默认 60s)只约束 rebalance 期间成员重新加入的时限,只有启用 `BlockRebalanceOnPoll` 时才会变成「处理慢被踢」的风险(linkx 未启用)。因此真实后果是:**处理与 offset 提交停滞;一旦因其他原因(成员增减等)触发 rebalance,未提交的批次会被新 owner 重读、整批重推**,而不是「不 poll 被踢」。
- **修复**:push 阶段加总预算或按 conv 分 lane;用 `PollRecords` 限制单批、按字节限流;修正代码/README 中 max.poll.interval 的错误依据;`RebalanceTimeout` 可按需显式设置,但它不是本问题的安全边界。

#### 3.2.4 sequencer 快照持续失败时内存无界增长(已确认)

- **位置**:[sequencer/worker.go:456](../internal/sequencer/worker.go)、[worker.go:619-620](../internal/sequencer/worker.go)。
- **机制**:`dedupNew` / `eventNew` / `dirty` 只增不减;快照失败时 `onPersisted` 又把旧条目回灌,`evictConvs` 只淘汰「干净且已持久化」的会话。触发条件是「Kafka 读正常、PG 快照写入持续失败」(PG 整体不可用时消费也会停,反而不会增长),此时所有会话变 dirty 且无法淘汰。
- **量级**:10 万 msg/s × 10 分钟 ≈ 1.9GB 的 dedupNew 加脏会话,单进程可被 OOM。docs 只说「不停服务、多重放一段」,未提 OOM。
- **修复**:给待持久化队列设硬上限,超限把背压传回 Kafka。

### 3.3 P2 缺陷

| 位置 | 问题 | 状态 |
|---|---|---|
| [conv/relay.go:228-277](../internal/conv/relay.go) | 只检查 `err`,不检查 `res.Invalid`;sequencer 判畸形时 `Seq=0`,代码仍 `MarkOutboxSent(seq=0)`,事件永久丢失且无告警。与 [ingress/service.go:382-385](../internal/ingress/service.go) 把 Invalid 当 Internal 的处理矛盾。**复核修正**:relay 自产记录的 Conv/Sender/Cmid 恒非空,而 sequencer 只在这三项为空时回 Invalid,该路径**当前不可达**,属防御性缺口(降 P2);但同一函数「任何错误都 deliverStop、无退避/死信/attempts 上限」的真实毒性可达(见 issue CV-01) | 复核修正:①降 P2、②升 P1 |
| [conv/store.go:495-515](../internal/conv/store.go) | `LoadUnsentOutboxByConv` 映射漏了 `Seq`(对比同文件 `LoadUnsentOutbox`)。**复核修正**:`seq` 与 `sent_ts` 在同一条 UPDATE 写入,`sent_ts=0` 的行 `seq` 恒为 0,`relay.deliverOne` 的 `row.Seq > 0` 短路是**死代码**(migration 0012 的意图未实现),漏映射无行为后果;应改为死代码清理 + 补真实路径单测 | 复核修正:降 P2(死代码) |
| [conv/membercache.go](../internal/conv/membercache.go)、[pusher/consumer.go](../internal/pusher/consumer.go) | kgo 未注册 rebalance 回调,分区迁走再迁回时旧实例仍持旧成员表(≤TTL 30s),窗口内可能推给已退群的人。**复核修正**:`putLocked` 覆盖旧 LRU 节点的竞态要求「并发调用 + 单次查库 ≥ TTL(30s)」,当前单 goroutine 消费不可达,仅作防御性清理 | 已确认 / ②不可达 |
| [archive/exporter.go](../internal/archive/exporter.go) | 导出任务 5 分钟租约无心跳,大对象/慢 S3 可超时,被另一实例重复抢跑并互相覆盖 token。**复核修正**:重复抢跑不是 claim 竞态(`FOR UPDATE SKIP LOCKED` 已防),是租约过期后的重复计算;对象内容确定、无数据损坏 | 已确认 |
| [presence/presence.go:219-233](../internal/presence/presence.go) | HSET+HEXPIRE 只是 DoMulti 管道、非事务;两命令之间进程死亡会留下无 TTL 的永久 field(本地账本随进程消失,不会再补)。**复核修正**:DoMulti 同批发送,仅「部分写入/连接中途断开」的窄窗口可触发,但非原子本身成立 | 已确认(窗口窄) |
| [conv/queries/outbox.sql](../internal/conv/queries/outbox.sql) | `MarkOutboxFailed` 无 `sent_ts=0` 条件,请求路径与 relay 并发时失败方会覆盖已投递行的 attempts/last_error(无正确性后果,仅污染统计);多实例 relay 无抢占重复 produce(靠幂等吸收,但无指标) | 已确认 |
| [store/consumer.go:146-169](../internal/store/consumer.go) | PG 永久性错误(约束 / schema 漂移)会让 `insertWithRetry` 无限重试、整个实例停摆,无死信路径。**复核确认**:重试期间停止 poll 但心跳独立,不会被踢组,进程重启前一直停摆 | 已确认 |
| [kafkarun/runner.go:320-369](../internal/sequencer/adapter/kafkarun/runner.go) | `onAssigned` 无条件覆盖旧 handle,旧 worker ctx 从未 cancel。**复核修正**:kgo 三个回调互相串行,`onAssigned` 只收 diff 新增分区,revoke/lost 必在再次 assign 前完成,「已有 handle 时再 assign」不可达,泄漏与 `ErrFenced` **无静态可达路径**,属防御性加固 | 部分属实(降 P2) |
| [sequencer/worker.go:358-366](../internal/sequencer/worker.go) | `LoadConvSeq`/`loadDedup` 一次瞬时失败就 `fatal` 整个进程(64 分区重启),应降级为暂停本分区消费/有限重试;`loadDedup` 的 ctx 取消同样被当 fatal(revoke/Close 竞态可致重启) | 已确认 |

### 3.4 有意的权衡(记录,不建议改)

- **同一连接的帧完全串行**处理(gwx 读循环就地回调),`handleSend` 同步等 seq:一条慢消息(最长 5s)会阻塞该连接后续所有帧,包括 Ping。顺序保证优先,可接受,但意味着连接级 head-of-line blocking。
- **relay 同步推送与定时扫描可能并发投递同一条 outbox**:靠 `cmid=evt-<id>` 幂等,不加锁(管理操作低频)。
- **多实例 relay 无 `SKIP LOCKED`**:重复 produce 约等于实例数,由 sequencer 去重吸收。

---

## 4. 性能瓶颈

### 4.1 链路量化

| 环节 | 每消息 / 每条成本 | 结论 |
|---|---|---|
| gateway 上行 | proto 编解码 Encode ~116ns / Decode ~167ns(实测),每连接串行 | 单连接约 1/端到端延迟 ≈ **100–200 msg/s**;总吞吐 = 并发连接数 / 延迟 |
| ingress | 群消息 **2 次串行 PG 点查**(封禁 → 成员视图),单聊 1 次;Kafka `ProduceSync`(AllISR + linger 2ms);等 NATS seq(双层 5s 超时) | 1 万 QPS 群消息 = **2 万点查/s**(README 已承认无缓存);无批量提交,每条一个 produce |
| sequencer | 每批 0–2 次 PG(会话序列 + 事件持久去重);4s/分区快照事务(约 8 条语句);去重内存 ≈ 吞吐 × 300s × ~74B | 单实例 CPU 上限约 1–3×10⁵ msg/s(估算);「每会话每小时一条」的最坏场景下 PG upsert 行数成为天花板 |
| pusher | 每条:成员查询(缓存命中后零查库)+ presence `DoMulti`(500/批、4 路并发)+ 每网关一次 RPC | 文档实测:万人群 **8.9ms/条**(其自述总成本 10–15ms/条,约合 65–100 msg/s/实例);十万人群无实测数据,按线性外推约 25–40 msg/s(估算);**扩 Kafka 分区无效,只能加实例** |
| store | 每 poll 批一次 `unnest` 批量 INSERT + 一次 offset commit | 批量效率高,非瓶颈 |
| presence 写 | 每次注册 1 RTT(HSET+HEXPIRE DoMulti);续期 500/批;注销逐条 HDEL | 断连风暴 / 关停时是 Redis 往返热点 |

### 4.2 未在 README「已知限制」里、但确实存在的性能硬伤

#### P1

1. **archive `loadMonth` 全量入内存** —— [archive/writer.go:199-236](../internal/archive/writer.go)、[writer.go:281-298](../internal/archive/writer.go):无 LIMIT 全量读 `[]Message`,再全量 JSONL 进 `bytes.Buffer`、再 zstd 压一遍,三份数据同时在堆上。≥1 msg/s 的会话一个月约 260 万行,body 500B 即 1.3GB → OOM,会连同进程的 export/GC 一起带走。
2. **archive 归档窗口方向错误** —— [archive/writer.go:94-118](../internal/archive/writer.go):`sealedMonths` 从「最新可封存月」往回最多取 3 个月;归档停摆或晚启用超过 3 个月后,**更老的月份永远不会被选中**,90 天热窗口契约失效。
3. **`ListDialogs` 成员计数代价** —— [read/queries/read.sql:60-81](../internal/read/queries/read.sql):每个会话一次 `count(*)` 相关子查询;`conv_member` 只有 PK(conv_id,uid) 与 uid 部分索引,**没有 `(conv_id) WHERE state=1` 的 index-only 路径**,必须逐成员回表;且列表无 LIMIT。50 个万人群约 50 万次回表。
4. ~~**单 poll goroutine 阻塞 dispatch**~~ —— **复核撤回(不属实)**:队列 256、暂停阈值 3/4,最多排到 193 就会 `PauseFetchPartitions`;而 franz-go 对 paused 分区既不发起新 fetch(`source.go:843`),也会在 `PollFetches` 时剥离已缓冲数据(`source.go:562-640`,`TestPauseIssue489` 有断言),所以 `in <- batch` 永远等不到 channel 满,「拖停 64 分区」不可达。真实的相关问题是**按批不按字节限流**:`queue_batches=256 × 4MiB` 是每分区约 1GiB 的理论内存上界(README 已列量级),应改为可配置的字节上限(P2)。

#### P2

| 位置 | 问题 |
|---|---|
| [sequencer/worker.go:266](../internal/sequencer/worker.go) | 每次 worker 启动(新 Claim)同步重载整个去重窗口:10 万 msg/s 时 3000 万条 ≈ 960MB 读回;3000 万条/2–3GB 是 README 已列的稳态设计内存,额外成本是启动/rebalance 的读回风暴 |
| [pgstore/store.go:223-227](../internal/sequencer/adapter/pgstore/store.go) | 每个快照事务都执行**全局** `PruneEventDedup`,64 分区每 4s 各一次 → 16 次/s 对同一索引的 DELETE;机制属实,但稳态下多为空范围删除,代价小于「争用行锁」的表述(复核修正:严重度偏高) |
| [gateway/push.go:99-106](../internal/gateway/push.go) | 慢消费者只计数不驱逐:连接「在线」却持续丢帧,`Failed` 只是聚合数,没有按连接阈值 Kick(复核补充,对应 issue GW-04 ②) |
| [gateway/push.go:79-97](../internal/gateway/push.go) | 对每个 uid 调 `Registry.Sessions`(单端也返回新切片 + 一次分片锁):万人群每条消息约 1 万次堆分配 + 1 万次锁;gwx 有为零分配设计的 `ForEach` 却未用 |
| [ingress/rules.go:69-97](../internal/ingress/rules.go) | 每条群消息两次串行 PG 点查,可合并成一条 `LEFT JOIN user_ban`(直接减半) |
| [history/service.go:24-32](../internal/history/service.go) | `MaxLimit=200` 按平均 1KB 估算,但 body 可到 64KB(网关帧上限):200×64KB=12.8MB 超过 gRPC 客户端默认 4MB 接收上限,触发 `ResourceExhausted`(全仓未设 `MaxCallRecvMsgSize`) |
| [media/media.go:290-338](../internal/media/media.go) | 下载忽略 `Range`(永远 200 全量、无 `Accept-Ranges`);每次下载 3 次 S3 往返;`Stat` 任何错误都映射 404 |
| [admin/store.go:95-150](../internal/admin/store.go) | 允许 sender-only / kind-only 过滤,但 `conv_msg` 只有 `(conv_id,seq)` 与 `(ts,conv_id,seq)`,这类查询要扫 64 分区全表 |
| 全项目 | **没有端到端压测基线**:唯一 benchmark 是 proto 编解码;README 的 QPS 数字没有可复现的压测入口,形态 A/B 切换前后也没有性能对比 |

### 4.3 文档已承认的架构性瓶颈(确认仍在,非新问题)

上行校验无缓存(每条 1–2 次 PG)、pusher 单分区串行且大群成员查询会放大成 PG 主要压力、推送可能早于落库、`ConvService` 无鉴权。这些是取舍而非缺陷,但**容量规划必须按 4.1 量化,不能按 README 的定性描述**。

---

## 5. 问题总表(按严重度)

> 2026-11-30 复核后重排:P1 16 条、P2 14 条(「已认证连接配额」并入 TLS 行;更细的拆分见 issue 清单 49 条)。`复核降级/撤回/新增` 的条目见「状态」列,依据见附录 C。

| # | 严重度 | 类别 | 位置 | 问题 | 状态 |
|---|---|---|---|---|---|
| 1 | P1 | 并发/生命周期 | `kafkarun/runner.go:450` | pause 状态跨 rebalance 残留 → 分区静默停摆(触发面比原描述更宽) | 已确认 |
| 2 | P1 | 并发/正确性 | `pusher/consumer.go:133` | push 阶段无预算 → 处理与 offset 提交停滞;franz-go 无 max.poll.interval 且不会因此踢组 | 已确认(论证修正) |
| 3 | P1 | 并发/内存 | `sequencer/worker.go:456` | 快照失败时 dedupNew/dirty 无界 → OOM | 已确认 |
| 4 | P1 | 正确性 | `conv/relay.go:196` | relay 失败无退避/死信/attempts 上限,一条毒素记录卡死全部会话投递 | 已确认 |
| 5 | P1 | 功能 | `gateway/conv.go:163` | 成员列表/会话列表超 64KB 时编码失败被吞,客户端永远收不到 | 已确认 |
| 6 | P1 | 可用性 | `cmd/gateway/main.go:236` | Redis 不可达网关起不来,与注释承诺相反 | 已确认 |
| 7 | P1 | 安全/配置 | `cmd/gateway`、`internal/clients/*` | TLS 可缺省、服务间明文、已认证连接无配额 | 已确认 |
| 8 | P1 | 工程 | `go.mod:59` | gwx 本地 replace,发布不可复现 | 已确认 |
| 9 | P1 | 工程/DB | `migrations/` | 无版本表、不可重跑、无 runner | 已确认 |
| 10 | P1 | 性能 | `archive/writer.go:199` | loadMonth 全量内存,活跃群 OOM | 已确认 |
| 11 | P1 | 性能/逻辑 | `archive/writer.go:94` | 归档窗口只取最新 3 个月,更老月份永久漏归档 | 已确认 |
| 12 | P1 | 性能 | `read/queries/read.sql:60` | ListDialogs 成员计数 O(Σ成员) 回表 + 无 LIMIT | 已确认 |
| 13 | P1 | 运维 | `cmd/archiver/main.go:218` | SIGTERM 退出码 1;非法 `-mode` 静默退出 0 | 已确认 |
| 14 | P1 | 可用性 | `ingress/ingress.go:168` | NATS 抖动时写路径整体不可用(文档称「不影响正确性」但未说可用性) | 已确认 |
| 15 | P1 | 正确性 | `gateway/handler.go:347` | 网关把「确定未写 raw」的校验失败与「可能已写」的 seq 超时一律断连 | 已确认 |
| 16 | P1 | 正确性 | `ingress/service.go:99` | SendAsService/UpdateCardState 的 gRPC 入口无 body 上限 → >64KB 消息永久不可推送、翻页不可读 | 复核新增 |
| 17 | P2 | 并发/资源 | `gateway/server.go:179` | 无服务端空闲超时,死连接回收变慢(内核 keepalive 与写超时兜底) | 复核降级 |
| 18 | P2 | 性能/内存 | `kafkarun/runner.go:450` | dispatch 队列按批不按字节限流,每分区约 1GiB 理论上界(原「单 poll 拖停」结论撤回) | 复核改写 |
| 19 | P2 | 正确性 | `conv/store.go:503` | ByConv 漏映射 Seq(死代码:seq 与 sent_ts 同 UPDATE,pending 行 seq 恒 0) | 复核降级 |
| 20 | P2 | 一致性 | `conv/membercache.go` | rebalance 不清缓存,TTL 窗口内可能推给已退群者(LRU 覆盖竞态不可达) | 已确认 |
| 21 | P2 | 并发 | `archive/exporter.go` | 导出租约无续租,租约过期后重复计算并覆盖 token | 已确认 |
| 22 | P2 | 并发 | `presence.go:219` | HSET+HEXPIRE 非原子 → 幽灵在线(窄窗口) | 已确认 |
| 23 | P2 | 正确性 | `store/consumer.go:146` | PG 永久错误无限重试,无死信(停摆但不会被踢组) | 已确认 |
| 24 | P2 | 架构 | `internal/clients/*` | client 反向 import 服务包(media 链入 11 个 gwx 包) | 已确认 |
| 25 | P2 | 架构 | `cmd/*/main.go` | 配置默认值三份、进程骨架只收敛一半 | 已确认 |
| 26 | P2 | 可观测性 | `internal/obs` | trace 未接异步链路、无 lag/积压指标、`_total` 会回退 | 已确认 |
| 27 | P2 | 性能 | `pusher/pusher.go:284` | 批内部分成功后整批重试 → 重复推送放大 | 已确认 |
| 28 | P2 | 性能 | 见 4.2 | 快照全局 prune、push 逐 uid 分配、history 放大、media Range、admin 无索引、慢消费者不驱逐 | 已确认 |
| 29 | P2 | 工程 | README/docs | 已知限制与文档漂移 | 已确认 |
| 30 | P2 | 正确性 | `conv/relay.go:228` | relay 不检查 `res.Invalid`(当前不可达的防御性缺口) | 复核降级 |

**P0:无。** 未发现确定的数据损坏、崩溃或可远程利用的安全漏洞;上述 P1 都是可用性 / 静默错误 / 发布风险级别。

---

## 6. 建议的修复顺序

### 上线前必须(安全 + 可用性,1–2 天量级)

1. 网关 TLS 默认必需;已认证连接配额(全局 / 每 uid / 每 IP)。
2. 给 `h.reply` 的编码失败加计数与 Warn;`CMD_CONV_MEMBERS` / `CMD_DIALOGS` 按帧预算截断或分页。
3. `kafkarun.stop()` 恢复被暂停分区;pusher push 阶段加总预算 + `PollRecords` 限批(修正 max.poll.interval 的错误依据);sequencer `dedupNew` 设硬上限。
4. 修 relay 的退避/死信/attempts 上限(保留 `res.Invalid` 检查作为防御)、archiver 退出码与 `-mode` 校验、`LoadUnsentOutboxByConv` 死代码清理。
5. 修 archive 的两个 P1(流式/分块 + 归档窗口方向)。
6. 网关区分「确定未写 raw」与「可能已写」的错误语义(校验失败不断连);`SendAsService`/`UpdateCardState` 加 body 上限(或拒绝 >64KB 内容);`setupPresence` 在 Redis 启动不可达时降级而不是拒启。

### 近期(1–2 周)

7. gwx 打 tag + CI 锁 SHA;引入迁移版本表 / runner + 空库全链迁移 CI。
8. `ListDialogs` 加 `(conv_id) WHERE state=1` 部分索引或 `member_count` 冗余列 + LIMIT;ingress 两条校验查询合并;admin 消息检索补 sender/kind 索引或强制 ts 边界。
9. 统一 cmd 进程骨架(`app.Run`)、配置默认值单一来源;`clients` 契约下沉。
10. 接 trace(ingress→raw→seq→store/pusher)+ lag / outbox 积压指标 + 日志采样。
11. 网关 `WithIdleTimeout` + 显式 TCP keepalive(或按 LastActive 巡检),并写明 L4 保活前提。

### 中期(与容量规划一起)

12. 补端到端压测基线(形态 A/B 各一套,含 1 万 QPS / 万人群场景),把 README 的数字变成可复现基准。
13. 评估 pusher 按 conv 分 lane 并行(会牺牲「分区保证同会话有序」,需先补代码级顺序保证)、ingress 校验缓存(需解决跨实例失效)、sequencer 快照去重窗口懒加载、dispatch 队列字节上限。
14. 更新 README「已知限制」与 docs 版本号,把已实现项移出。

---

## 7. 验证记录与残余风险

**已实测(2026-11-29 初查)**

- `go build ./...`、`go vet ./...`:通过。
- `go test -race ./...`:47 个包中 33 个有测试的包全部 ok、14 个无测试文件;集成测试因未配 `PG_TEST_DSN` / `REDIS_TEST_ADDR` 自动 skip。
- `go test -bench . -benchmem ./internal/gateway/`:4 项通过(proto Encode 116ns / 1 alloc、Decode 167ns / 4 allocs)。

**复核阶段补充实测(2026-11-30)**

- `go build ./...`、`go vet ./...` 通过;`go test -race ./...` 全部通过(包数同上)。
- `go list -deps ./cmd/media | grep -c github.com/plsenp/gwx` = **11**(与「media 链入 11 个 gwx 包」一致)。
- archiver:非法 `-mode=foo` 退出 0 且无日志;SIGTERM 15/15 退出 1(stderr `archiver stopped err="context canceled"`)。
- migrations:`ls migrations/ | wc -l` = 12(缺 0005);空库按序执行 12/12 成功;`pg_tables` 无 `%migration%` 表;重跑 0007 报 `relation "conv_msg_p00" already exists`(非主键冲突)。
- franz-go v1.22.3:无 `max.poll.interval`;paused 集合只在 init/Pause/Resume 修改、assign/revoke 不清除;`SessionTimeout` 默认 45s、`RebalanceTimeout` 默认 60s;组管理与 poll 解耦,不 poll 不会被踢。
- 全仓仅 4 个 benchmark(均在 `internal/gateway/protocol_bench_test.go`)。
- Go `net.Listen` accept 连接默认开 TCP keepalive(macOS/Go1.27.3 实测 `SO_KEEPALIVE=8, TCP_KEEPIDLE=15`)。

**已逐条读码复核的 P1**

kafkarun pause 残留(并核对 franz-go paused 语义与 assign/revoke 路径)、gateway 无 idle timeout(全仓 grep 无 `IdleTimeout`)、`h.reply` 吞编码错误、`setupPresence` 启动失败路径、archiver 退出码与 mode、relay 失败处置、ByConv 死代码、archive loadMonth/sealedMonths、pusher 预算边界、`ListDialogs` SQL 与索引、SendAsService body 上限。

**仍待确认(建议按需实测)**

- store 毒消息的实际触发面(broker `max.message.bytes` 与 `MuteMember.reason` 长度组合);
- 慢网关黑洞场景下 `pushclient` 连接是否复用(影响 pusher 预算问题严重度);
- `archive.listConvs` 在 6 亿行下的 EXPLAIN 计划;
- 所有慢 / 黑洞网络类结论都来自代码推演,未做故障注入;真实部署的 L4 源 IP 保留行为会影响网关配额相关判断。

**未覆盖**

`sdk/`(按要求排除);`gwx` 内部除 std / outq / registry / reaper / session / broadcast 外的实现细节;真实 PG/Redis/Kafka 故障注入与多网关端到端压测。

---

## 附录 A:与 README「已知限制」的差异

README 的已知限制章节整体是诚实的,但以下条目已经过期或与代码不符,应按本报告更新:

| README 说法 | 代码现状 |
|---|---|
| `conv_msg` 没有归档策略,消息只增不减 | 0007 已 64 分区、0008 已有冷表与导出,archive 已实现 |
| pusher 不缓存成员列表 | `conv.NewMemberSource` 默认开启缓存(缓存见 [membercache.go](../internal/conv/membercache.go)) |
| `ConvService` 没有鉴权 | `internal/caller` 已提供令牌 + 调用方白名单,`caller.Settings` 默认拒绝(注:`actor_uid` 仍由调用方自报,授权问题部分存在) |
| e2e 手工跑,不是 CI | `.github/workflows/e2e.yml` 已每日定时 + 手动触发(`ci.yml:8` 注释与 `e2e/README.md:13` 仍有旧说法) |
| NATS「只是加速通道,丢了不影响正确性」 | 正确性确实不受影响,但 `Send` 同步等 seq 且超时 5s:丢失时写路径整体不可用,README 未说明可用性影响(该引文实际在 README 依赖章节,不在「已知限制」章节) |

## 附录 B:审查覆盖矩阵

| 模块 | 覆盖 |
|---|---|
| `internal/sequencer` + kafkarun + pgstore + natsreply | 逐行 |
| `internal/gateway` 全部源文件 + `internal/clients` + `internal/presence` | 逐行(并下钻 gwx 的 std/outq/registry/reaper/session/broadcast) |
| `internal/ingress`、`internal/conv`、`internal/read`、`internal/history`、`internal/caller` | 逐行 |
| `internal/store`、`internal/pusher`、`internal/archive`、`internal/media`、`internal/bizevent`、`internal/admin` | 逐行 |
| `internal/wire`、`internal/app`、`cmd/*`、`migrations`、CI、README/HANDOVER/docs | 逐行 / 通读 |
| `proto/` | 契约阅读(生成物未逐行) |
| `sdk/` | 不在本次范围 |

## 附录 C:2026-11-30 复核修订记录

本报告于 2026-11-30 按独立复核结论修订。复核方法:6 路按模块并行,逐条核对代码证据、外部依赖源码(franz-go v1.22.3、gwx、rueidis)与可实测项;复核报告见 [docs/review-2026-11-verification.md](review-2026-11-verification.md);6 份模块级逐条证据在 `.tmp/review-verify/`(临时目录,不入库)。修订分为四类:

### C.1 撤回 / 降级(原结论不成立或过强)

| 原条目 | 原结论 | 修订后 | 依据 |
|---|---|---|---|
| §4.2 P1 #4、§5 #14、issue SQ-03 | 单 poll goroutine 被慢分区拖停 64 分区(P1) | **撤回**(不属实) | 队列 256、暂停阈值 3/4,最多排到 193 即 pause;franz-go 对 paused 分区不发新 fetch(`source.go:843`)且 poll 时剥离缓冲(`source.go:562-640`),channel 到不了满。改写为 P2「dispatch 队列按批不按字节限流」 |
| §3.2.2、§5 #2、issue GW-01 | 无空闲超时 → 半开连接**永久**驻留(P1) | **降 P2**,「永久」改为「回收变慢」 | Go `net.Listen` accept 连接默认开 TCP keepalive(实测 `TCP_KEEPIDLE=15`),进程被杀走 FIN/RST,gwx std 10s 写超时兜底;「永久」只在 L4 代保活前提下成立 |
| §3.3、§5 #5、issue CV-01 ① | relay 忽略 `res.Invalid` → 事件静默丢弃(P1) | **①降 P2**(防御性缺口) | relay 自产记录 Conv/Sender/Cmid 恒非空,sequencer 只在这三项为空时回 Invalid,路径当前不可达;同函数「无退避/死信」的真实毒性可达,保留 P1(②) |
| §3.3、§5 #17、issue CV-02 ① | ByConv 漏映射 Seq → 已定序事件重复 produce | **降 P2(死代码)** | `seq` 与 `sent_ts` 同一条 UPDATE 写入,`sent_ts=0` 的行 `seq` 恒为 0,seq 短路不可触发;migration 0012 意图未实现 |
| §3.3、issue CV-03 ② | putLocked 覆盖 LRU 竞态 | **不可达**,仅作防御性清理 | 要求并发调用 + 单次查库 ≥ TTL(30s),当前单 goroutine 消费 |
| §3.3、issue SQ-05 | onAssigned 覆盖导致 goroutine 泄漏 / ErrFenced | **无可达路径**,降为防御性 | kgo 三个回调互相串行,onAssigned 只收 diff 新增分区 |
| issue PL-02 | 重跑 0007「撞主键失败」 | **机制更正**:分区子表名已存在 | 实测 `relation "conv_msg_p00" already exists`;缺 0005 在 `0003_conv.sql:17-19` 有注释说明 |

### C.2 外部依赖事实更正

- **§3.2.3 / issue PU-01**:原文「franz-go 没有 max.poll.interval,实际是 RebalanceTimeout 默认 60s 约束」不准确。franz-go 的组管理与 poll 解耦,**长时间不 poll 不会被踢组**;`RebalanceTimeout`(默认 60s)只约束 rebalance 期间重新加入,只有启用 `BlockRebalanceOnPoll` 才会因处理慢被踢(linkx 未启用)。真实后果改为「处理与 offset 提交停滞;rebalance 时未提交批被重读」。
- **§3.2.1**:kgo paused 持久语义引用行号更正为 `consumer.go:766-787`;并确认 assign/revoke **不清除** paused 集合(原文 §7 的「仍待确认」条目已删除)。
- **§4.1**:benchmark 数字按复核实测更新(Encode 116ns/1 alloc、Decode 167ns/4 allocs);pusher 吞吐口径改为「8.9ms/条,自述总成本 10–15ms/条,约合 65–100 msg/s/实例」,十万人群标注为线性外推估算。

### C.3 新增(复核发现、原文未覆盖)

1. **SendAsService / UpdateCardState 的 gRPC 入口无 body 上限**(默认 4MB):可写入 >64KB 内容,该消息永远推不出去(PushService 整条 `InvalidArgument`,pusher 不重试)且翻页拿不到(`handleHistory` 单条超帧 `CodeInternal`);`handler.go:483` 的「ingress 侧也拦 MaxPayload」注释对 gRPC 路径不成立。已补为 §5 #16 与 issue IN-04。
2. **Redis 启动不可达 → 网关拒启**(原文 §5 #7)已拆为 issue GW-06。
3. **admin 消息检索无索引**(原文 §4.2 P2 表)已拆为 issue AD-01。
4. `loadDedup` 的 ctx 取消被当 fatal(revoke/Close 竞态可致整进程重启)。
5. `stop()` 串行等最终快照,最坏 N×10s 可超 `RebalanceTimeout` 60s(`Close()` 已并发化,revoke 路径未做)。
6. `presence.Check` 把 HEXPIRE 返回 `-2` 也判成版本不支持 → `setupPresence` fail-closed,网关拒绝启动。
7. `gateway_failed_total` 指标名不副实(`reply` 编码/发送失败不计数);authclient 的 Hit/Miss/Stale 计数器未接 Prometheus。
8. `-once -mode=foo` 会落 default 分支直接跑一轮归档。
9. media 下载 60s 硬超时覆盖整个传输,慢网大对象被中途截断。

### C.4 文档自身修正

- 规模统计:`internal` 包数 21→22(23 个目录);测试文件 84→86;行数口径改为「约 5.3 万行(`internal/`+`cmd/`+`proto/`,含测试;全仓约 5.9 万行)」。
- 工具验证:`go test -race ./...` 由「42 个包全部 ok」改为「47 个包中 33 个有测试的包全部 ok、14 个无测试文件」。
- 人日统计:issue 清单原「P1 约 17.5 人日」按汇总表实为 19.5 人日;修订后共 49 条、约 48 人日(17 个 P1 约 19.5 人日、32 个 P2 约 28.5 人日)。
- 状态标注矛盾:删除 §7 中「kgo 是否清除 paused」待确认项(已确认);§3.2.1 与 §7 的不一致已消除。
- 严重度矛盾:relay Invalid 在 §3.3、§5、issue 清单三处已统一为「①P2 防御性 / ②P1 可用性」。
- 漏拆补齐:原文 §5 #7(Redis 不可达)、§4.2 P2 admin 索引两处已拆为 issue(GW-06、AD-01)。
- §6 修复顺序与 issue 批次表对齐(IN-01/IN-02 等 P1 已覆盖;GW-01 移入「近期」)。
- §4.2 P2 表补入「慢消费者不驱逐」行(对应 issue GW-04 ②)。
