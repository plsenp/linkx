# review-2026-11 两份文档复核报告

> 状态：**历史快照（2026-11），不再随代码更新**。复核结论已用于修订主报告与
> issue 清单；49 条 issue 已在 2026-12 全部处理，完成情况见
> [docs/handover-2026-12.md](handover-2026-12.md)。
> 关联：[docs/review-2026-11.md](review-2026-11.md)（主报告，已按本复核修订）、[docs/review-2026-11-issues.md](review-2026-11-issues.md)（issue 清单，已按本复核修订）。
> 说明：本报告的裁定统计针对**修订前的 45 条版本**；修订后清单为 49 条（17 P1 / 32 P2），差异见两份文档末尾的「复核修订记录」。
> 复核对象：`docs/review-2026-11.md`、`docs/review-2026-11-issues.md`
> 基线：HEAD `0a120fe`（与审查文档同日、同一 HEAD）
> 复核日期：2026-11-29
> 方法：6 路按模块并行静态复核（gateway+ingress / conv+pusher / sequencer / store+archive+media+presence / read+history+clients / platform+obs+perf+docs），每路逐条读码核对 + 外部依赖源码核对（franz-go v1.22.3、gwx、rueidis）+ 可实测项实测；未修改任何业务代码。
> 详细证据：6 份模块级逐条报告（约 18 万字符）在 `.tmp/review-verify/`（临时目录、不入库），文件名为 `gateway-ingress.md`、`conv-pusher.md`、`sequencer.md`、`store-archive-media-presence.md`、`read-history-clients.md`、`platform-obs-docs.md`；本文件是汇总结论。

## 0. 总体结论

| 维度 | 结果 |
|---|---|
| 45 条 issue 裁定 | **属实 28 / 部分属实 16 / 不属实 1 / 无法静态确认 0** |
| 17 条 P1 裁定 | **属实 12 / 部分属实 4 / 不属实 1** |
| 核心结论可靠性 | 高：绝大多数问题有直接代码证据，行号准确率很高（152 个文档内链接全部有效，抽查行号基本精确） |
| 需要修正的硬伤 | 1 条 P1 结论不成立（SQ-03）；1 处外部依赖事实错误（franz-go 无 max.poll.interval 语义）；3 条 P1 的后果/严重度需修正；2 条 P2 因果不成立 |
| 文档自身质量 | 存在统计数字偏差、状态标注矛盾、漏拆 2 条问题、§6 与 issue 批次优先级不一致 |

**一句话结论**：两份文档整体可信，可作为修复排期依据；但 **SQ-03 必须撤回**，**§3.2.3 / PU-01 的 franz-go 论证必须改写**，**GW-01、CV-01、PL-02 需降级或补充前提**，另有 2 条 P2 的因果链不成立需改为「防御性」。

## 1. 必须修正的结论（按影响排序）

### 1.1 SQ-03 不属实（唯一「不属实」）—— 建议撤回该 P1

- 文档断言：单 poll goroutine 用阻塞 `case in <- batch` 投递批次，一个分区 worker 卡住会拖停全部 64 个分区的拉取（主报告 §4.2 P1 #4、§5 #14「已确认」，issues SQ-03 P1）。
- 反证：
  - 队列容量 256，暂停阈值 `len(in) > cap(in)*3/4` = **最多排到 193 就 pause**（runner.go:459-472）。
  - franz-go 对 paused 分区：新 fetch 请求被跳过（`source.go:843`），已缓冲数据在 `PollFetches` 时被 `takeBuffered(paused)` 剥离（`source.go:562-640`，`TestPauseIssue489` 有断言）。
  - 因此 `len(in)` 峰值 ≈193，永远到不了 256，`in <- batch` 不会阻塞；「拖停 64 分区」不可达。
- 处理建议：删除「poll 停摆」结论；保留其中真实的问题——「256 批 × 4MiB = 每分区 ~1GB 理论上界、按批不按字节限流」改记为 P2 内存/背压问题（README 已部分承认量级）。

### 1.2 franz-go 论证错误（主报告 §3.2.3 的「放大」段、PU-01 背景/验收）—— 必须改写

- 文档断言：franz-go 没有 max.poll.interval，「实际是 `RebalanceTimeout` 默认 60s 约束」，长时间不 poll 会在 rebalance 后丢分区、整批重推。
- 核对结果（franz-go v1.22.3 源码）：
  - 确实**没有** max.poll.interval 配置；但组管理与 poll 是**解耦**的（心跳/组管理在独立 goroutine），**不 poll 不会被踢出组**。
  - `RebalanceTimeout`（默认 60s，`config.go:721`）只约束 rebalance 期间成员重新加入的时限；只有启用 `BlockRebalanceOnPoll` 时才会变成「处理太慢被踢」的风险——linkx 未启用（全仓无命中）。
  - `SessionTimeout` 默认 45s（`config.go:720`），是心跳存活窗口，也不是 poll 间隔。
- 仍然成立的部分：push 阶段无总预算（`deliverWithBudget` 只对路由错误计时，`pushAll` 每条同步等 3s）导致处理/提交停滞；未提交批次在**其他原因触发**的 rebalance 后会被新 owner 重读。建议把「显式 `RebalanceTimeout`」这条无依据的验收项换成「`PollRecords` 限批 + 修正 max.poll.interval 注释 + push 总预算」。
- 附带事实：max.poll.interval 误认是**仓级现象**（7 处代码 + README + changelog），不是文档孤例。

### 1.3 三条 P1 的严重度/后果需修正

| ID | 文档断言 | 复核裁定 | 修正建议 |
|---|---|---|---|
| GW-01（§3.2.2 同） | 无空闲超时 → 半开连接**永久**驻留、推送**永远**打向死连接 | 部分属实：缺陷本体成立，但「永久」被夸大 | Go `net.Listen` accept 的连接默认开 TCP keepalive（macOS/Go1.27.3 实测 `SO_KEEPALIVE=8, TCP_KEEPIDLE=15`，Linux 同为 15s 起探），NAT 黑洞最迟数分钟被内核判死；进程被杀会走 FIN/RST；gwx std 写超时默认 10s 也会关卡住的连接。「永久」只成立于「L4 代理替后端保活 TCP 且无 idle 超时」这一未写明前提。建议 P1→P2 或补前提 |
| CV-01 | relay 忽略 `res.Invalid` → 事件静默丢弃（P1） | 部分属实：① Invalid 路径**当前不可达**；② 无退避/死信/attempts 只写不读**属实且可坐实** | 拆分：① 降为 P2 防御性加固（relay 自产记录 Conv/Sender/Cmid 恒非空，sequencer 只在这三项为空时回 Invalid；且 `res.Busi` 在 relay 路径不可产生）；② 保持 P1 并改用可达毒素举例：`SetMute` 的 reason 无长度上限 → 超 broker `max.message.bytes` 的 ConvEvent 让 relay 最早一行永久卡死 |
| PL-02 | 迁移无版本治理、0007 不可重跑「撞主键失败」 | 部分属实：无版本表/runner/缺 0005 属实；重跑机制说错 | 实测重跑 0007 报 `relation "conv_msg_p00" already exists`（分区子表名冲突，BEGIN 已回滚），不是主键；缺 0005 在 `0003_conv.sql:17-19` 有注释说明原因，「说明原因」验收项已部分满足 |

### 1.4 两条 P2 因果链不成立（建议改为「防御性」或删除）

- **CV-02 ①**：`LoadUnsentOutboxByConv` 漏映射 `Seq` 属实，但「已定序未标记 → 同步路径重复 produce」因果不成立——`seq` 与 `sent_ts` 在同一条 UPDATE 写入（outbox.sql:39-41），`sent_ts=0` 的行 `seq` 恒为 0，`relay.go:239-246` 的 seq 短路是**死代码**（唯一覆盖它的单测用 fake row 硬塞 `Seq:7`）。migration 0012 的意图（Send 成功但标记失败→凭 seq 跳过 produce）在实现上无法发生。建议改写为「死代码清理 + 补真实路径的单测」。
- **CV-03 ②**：`putLocked` 覆盖同 key 不移除旧 LRU 节点属实，但触发要求「并发调用 + 单次查库 ≥ TTL(30s)」，当前 pusher 单 goroutine 消费、缓存无其他调用方，**生产不可达**。主报告标「已确认」过强，应降为防御性。
- 相邻：**SQ-05**（onAssigned 覆盖 handle）缺防御属实，但 kgo 三个回调互相串行 + `onAssigned` 只收 diff 新增分区，revoke/lost 必在再次 assign 前完成 → 泄漏/ErrFenced **无静态可达路径**，P2 偏高。

## 2. 部分属实条目（16 条）修正要点

| ID | 仍成立 | 需修正 |
|---|---|---|
| GW-01 | 无 idle 超时、无 LastActive 巡检 | 「永久驻留」夸大（见 1.3） |
| GW-04 | ② 慢消费者只计数不驱逐 | ① 上下行帧差窗口只有 1–25 字节且取决于 cmid 长度；文本消息受 `ContentRules` 4000 rune 限制（约 4–12KB）根本到不了 64KB 边界，只有 custom/card 可触发 |
| CV-01 | 见 1.3 | ① 路径不可达；`res.Busi` 在 relay 路径不可产生 |
| CV-02 | 漏映射、MarkFailed 无 CAS、无指标 | ① 因果不成立（见 1.4）；② 只是污染已投递行 attempts/last_error，无正确性后果 |
| CV-03 | rebalance 不清缓存（≤30s 有界信息泄露） | LRU 竞态不可达（见 1.4） |
| PU-01 | push 阶段无预算、慢网关拖长处理 | franz-go 论证错误（见 1.2） |
| SQ-04 | ① 只读查询一次失败整进程 fatal 属实 | ② 重载发生在 **worker 启动**（`worker.go:219→266-290`）而非 Claim 内；3000 万条/2–3GB 是 README 已列的**稳态设计内存**，不是 reload 额外开销；「自动调小窗口」会破坏 `DedupWindow≥2×DeliveryTimeout` 正确性下界 |
| SQ-05 | 覆盖 handle、旧 ctx 不 cancel 属实 | 泄漏/ErrFenced 无静态可达路径（kgo 回调串行 + diff assign） |
| SQ-06 | ① `_total` rebalance 后回退属实；② fencing 后静默 0 分区属实 | ③ 约束时长应看 **RebalanceTimeout 60s** 而非 session_timeout；④ 16 次/s 空范围索引 DELETE 稳态代价小，「争用行锁」夸大 |
| AR-04 | 全表遍历、串行 HEAD、无持久化游标属实 | 「百万级一轮无法完成」量级偏高（按内网 HEAD RTT 2–5ms，100 万行约 33 分钟–1.4 小时，24h 周期内可完成） |
| PR-02 | 每连接同步 HDEL、HEXPIRE 错误全归为版本不支持属实 | 「拖住 15s shutdown」夸大（rueidis 自动 pipeline + 并发 OnClose + 300ms opTimeout）；且错误误分类后果更重：`setupPresence` 对它 fail-closed → 网关**拒绝启动** |
| PL-02 | 见 1.3 | 重跑机制说错 |
| PL-06 | Entry 门面过宽（6 serve/close + 6 getter）属实 | 「cmd 仍复刻关停顺序」不成立：core/ingress 都调同一个 `wire.ShutdownEntry` 且有单测；真正重复的是 `g.Go` 子系统注册样板（core 7 个 vs ingress 4 个） |
| PL-07 | 队列/缓存默认值巨大（≈6GiB / 64GiB）且无启动上限校验属实 | 「内层最坏 15s」不成立：gateway→IngressService.Send 路径由 `Service.deliver` 的同一个 5s 包住 produce+等回复；15s 只出现在绕过 Service 的 relay 直调路径。真实问题是外层 5s == 内层 5s 无余量 |
| OB-02 | consumer lag / outbox 积压指标确实没有 | 「推送失败率无指标」错误：`internal/wire/metrics.go:35/41` 已注册 `pusher_failed_total` / `pusher_dead_total`，可算失败率 |
| DOC-01 | 已知限制 3 条过期、docs 版本停在 0012、e2e CI 漂移、adminclient 待办过期均属实 | 「bizevent 仅 e2e 使用却标可用」偏主观：README 该行本身写「参考实现，供后续业务接入」，包内有 302 行测试 |

## 3. 主报告独立断言裁定（未拆成 issue 的）

| 位置 | 断言 | 裁定 |
|---|---|---|
| §5 #7 | Redis 不可达网关起不来，与注释承诺相反 | **属实**（`rueidis.NewClient` 拨号失败即 return err；注释承诺「只记日志」） |
| §5 #8 | 网关 TLS 可缺省只 WARN、服务间 insecure | 属实 |
| §4.2 P2 admin 行 | sender-only/kind-only 过滤无对应索引 | 属实（`conv_msg` 仅 PK(conv_id,seq) 与 (ts,conv_id,seq) 索引） |
| §3.3 `runner.go:350` | onAssigned 覆盖旧 handle、claim 复用致 ErrFenced | 部分属实（见 §2 SQ-05） |
| §3.3 `worker.go:358` | LoadConvSeq 一次失败 fatal 整进程 | 属实 |
| §3.3 `store/consumer.go:146` | PG 永久错误无限重试无死信 | 属实 |
| §4.2 P2 `worker.go:266` | Claim 同步重载去重窗口 | 部分属实（重载在 worker 启动，且是设计内存） |
| §4.2 P2 pgstore prune | 64 分区每 4s 全局 PruneEventDedup 争用 | 机制属实，严重度偏高 |
| §3.4 权衡 | relay 并发投递靠 cmid 幂等、多实例无 SKIP LOCKED | 属实 |
| 附录 A | 5 行 README 差异 | **全部成立**（NATS 引文实际在 README:98 依赖章节而非「已知限制」章节；ConvService 鉴权需限定「actor_uid 仍自报」） |
| §7 验证记录 | build/vet/benchmark 数字 | 属实（实测 Encode 116ns/1 alloc、Decode 167ns/4 allocs；「42 个包」数字不符：实测 47 包中 33 个有测试包全 ok、14 个无测试文件） |

## 4. 文档自身的一致性问题

1. **统计偏差**：`internal` 写「21 个包」，实际 23 个目录（22 个直接含 Go 文件）；「84 个测试文件」，实际全仓 86 个（internal+cmd+proto 81 个）；「5.9 万行 Go（不含 sdk）」口径不符：internal+cmd+proto 含测试 52,666 行、全仓含 e2e/sdk 59,279 行。
2. **人日统计**：「P1 17 个（约 17.5 人日）」错误——按汇总表预估列实际 **20 人日**；总数 47.5 ≈「约 48」可接受。
3. **状态标注矛盾**：主报告 §3.2.1 标「已确认（已核对 kgo consumer.go:744-786）」，但 §7「仍待确认」又列「kgo 在 revoke/assign 时是否清除 paused 集合」——本次复核已确认 **assign/revoke 不清除**，§7 该条应删除；且 kgo 引用行号应为 766-787。
4. **issue 清单漏拆 2 条**：主报告 §5 #7（Redis 不可达网关起不来）、§4.2 P2 admin 索引问题，均未拆成 issue。
5. **严重度自相矛盾**：relay Invalid 在 §3.3 列为 P2、在 §5 #5 列为 P1、issue CV-01 又是 P1。
6. **§6 修复顺序与 issue 批次表不一致**：PL-01/PL-02/RD-01 在批次表属「上线前」而 §6 放在「近期」；IN-01/IN-02/SQ-03 三个 P1 在 §6 **完全未覆盖**。
7. **§4.2 P2 表少一行**：GW-04 的「慢消费者不驱逐」在主报告 §4.2 表里没有对应行（只存在于 issue 清单）。
8. **§4.1 量化口径**：「pusher 8.9ms/条 ≈ 110 msg/s/实例」把文档自述的总成本（10–15ms/条）与实例端到端吞吐混用；「十万人群 25–40 msg/s」无出处。

## 5. 复核中新发现（文档未覆盖）

1. **[P1 级] SendAsService / UpdateCardState 的 gRPC 入口无 body 大小检查**（默认 4MB），可写入 >64KB 的 content；该消息**永远推不出去**（PushService 整条 `InvalidArgument`，pusher 不重试）且**正常翻页拿不到**（`handleHistory` 单条超帧直接 `CodeInternal`）。`handler.go:483` 注释「ingress 侧也拦 MaxPayload」对 gRPC 路径不成立。比 GW-04① 的窄窗口严重得多。
2. `loadDedup` 的 ctx 取消被当 fatal（`worker.go:218-221` 未走 `exit()` 容错）→ revoke/Close 与初次去重加载竞态可致整进程重启。
3. `stop()` 串行等最终快照，最坏 N×10s 可超 `RebalanceTimeout` 60s（`Close()` 已并发化，revoke 路径未做）。
4. SQ-01 触发面比文档更宽：未开 `BlockRebalanceOnPoll`，revoke 可与 poll 并发，`dispatch` 可能在 `stop()` 摘 handle 后才 Pause。
5. `presence.Check` 的 `ttls[0] < 0` 把 HEXPIRE 返回 `-2`（field 不存在）也判成版本不支持 → `setupPresence` fail-closed，网关拒绝启动。
6. media 下载 60s 硬超时覆盖整个传输，慢网大对象会被中途截断（只打 Warn）。
7. `gateway_failed_total` 指标名不副实：`reply` 编码/发送失败只打 Debug、不计数。
8. authclient 的 Hit/Miss/Stale 计数器已存在，但只在进程退出打 Info 日志，未接 Prometheus。
9. `outbox.seq` 短路是死代码（migration 0012 意图未实现）；证据单测用 fake row。
10. e2e「未进 CI」漂移还在 `ci.yml:8` 注释与 `e2e/README.md:13`；adminclient 文档是「修好又被改回」的回归（1302369 → 88c2c65）。
11. `-once -mode=foo` 会落 default 分支直接跑一轮归档。
12. `conv.sql` 的 LoadMemberView 注释「校验热路径只打这一条」与实际两次往返矛盾。

## 6. 优先级建议（对修复排期的影响）

- **立即撤回/改写**：SQ-03（不属实）、§3.2.3 franz-go 段落、CV-02① 因果。
- **保持 P1**：GW-02、GW-03、IN-01、IN-02、SQ-01、SQ-02、AR-01、AR-02、RD-01、PL-01、PL-03、PL-04、CV-01②（重写后）。
- **P1→P2 / 补前提**：GW-01（补 L4 保活前提或降级）、PU-01（重写后保留，机制降为内存/停滞而非被踢组）、PL-02（保留但修正机制）。
- **P2 降为防御性/删除**：CV-02①、CV-03②、SQ-05 的后果部分。
- **新增 P1**：SendAsService 大 body 无上限导致消息永久不可推送。
