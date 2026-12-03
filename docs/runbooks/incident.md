---
id: runbook-incident
title: 排障手册
type: runbook
status: active
area: ops
owners: shen
updated: 2026-12-04
review_after: 2027-06-04
related: runbook-alerts, sequencer-operations, runtime-observability
---

# 排障手册

> TL;DR:先按症状分叉,不要从「消息丢了」开始查整条链路。ack 只代表定序,store 落库
> 与 pusher 推送是并行消费者;有推送没历史、有历史没推送是两个独立问题。
> 适用:线上值班与故障复盘 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- **客户端收不到 ack**:查 raw 是否积压 → sequencer 是否在消费 → NATS reply 是否回。
- **ack 有、历史没有**:查 `store.enabled`、store 消费组是否撞组、消费是否追平
  (`stored_ts - ts`)。
- **有推送没历史 / 有历史没推送**:store 与 pusher 并行读 kafka-seq,分别查。
- **推送全是 offline**:查 `gateway_addr`、端口是否等于 `grpc_listen`、两端 Redis 是否
  同一套 `addr/db/key_prefix`。
- **seq 跳号**:先看 sequencer 日志有没有 `raw offset gap`,那是 raw 被截断或 topic
  重建的信号,属于数据丢失级。

## 步骤

### 1. 先划边界

| 层 | 看什么 | 典型症状 |
|---|---|---|
| 客户端 ↔ gateway | TLS/WS 握手、`CMD_AUTH`、连接数 | 连不上、认证失败、被顶号 |
| gateway ↔ ingress/core | gRPC 错误、`send_timeout` | 有 ack 超时、`RETRY` / `TIMEOUT` |
| ingress → raw | Kafka 写入、NATS 回复 | 收不到 ack、`linkx_ingress_seq_reply_timeouts_total` |
| sequencer | lag、`raw offset gap`、快照 | seq 跳号、seq 长时间不前进 |
| store | 消费 lag、`stored_ts - ts`、永久错误 | 有 ack 没历史 |
| pusher | `dead` / `offline` / 预算耗尽 | 有历史没推送、推送漏人 |
| Redis presence | `online:<uid>`、TTL | 推送找不到人、offline 高 |

先确定「哪一段断了」,再进对应模块。不要把所有症状都归因于 sequencer。

### 2. 症状 → 排查顺序

#### 客户端一直收不到 ack

1. 客户端是否已认证?未认证的非 Auth 命令会回 `UNAUTHED`。
2. `raw` topic 是否有积压;ingress 是否在写。
3. sequencer 是否在消费;`linkx_sequencer_processed_total` 是否增长。
4. NATS reply 是否回;`linkx_ingress_seq_reply_timeouts_total` 是否增长。
5. 网关是否因 `TIMEOUT` 断连;客户端应重连并用同一 `cmid` 重发。

NATS 只是加速通道,丢了客户端会重试并命中去重拿回原 seq。若 `raw` 有记录但永远
没有 ack,重点查 sequencer worker 与 NATS 订阅。

#### ack 有,历史没有

1. `store.enabled` 是否被关(形态 A);形态 B 的 `cmd/store` 是否在跑。
2. store 消费组是否与 sequencer 撞组:撞组会互相抢分区且不报错。
3. store 是否追平:比较 `stored_ts - ts`;lag 指标是否下降。
4. 是否有永久错误被跳过:`linkx_store_insert_permanent_errors_total > 0` 意味着
   这部分数据永久缺失,需要人工补。
5. 查询的历史方向/锚点是否正确;冷区数据要异步导出,不是直接可见。

#### 有推送没历史 / 有历史没推送

- 两者是独立消费者,不要当同一个问题。分别看 store lag 与 pusher lag。
- 推送可能**早于**落库:客户端收到推送后立刻拉历史,少一条是正常时序。补缺口
  (FORWARD)不能「拉一次就断定没漏」,要再确认一次。
- 有历史没推送:优先查 pusher `dead` / `offline` / `push_budget_exhausted`,以及
  目标网关是否可达。

#### 推送全是 offline

1. gateway 的 `gateway_addr` 是否是 pusher 能拨到的 `host:port`。
2. 端口是否等于 `grpc_listen`(默认 9091)。
3. 两端 Redis 的 `addr` / `db` / `key_prefix` 是否同一套;不同库会表现为
   「推送永远找不到人」且没有报错。
4. gateway 是否刚崩溃:TTL(默认 90s)内旧记录还在,属正常窗口。
5. `online:<uid>` 的值是否真的是该网关地址;`HVALS` 直接看。

#### 群里有个人收不到

1. `conv_member.state` 是否是 2(退群)/ 3(被踢);不在群本来就不在收件人里。
2. 如果是退群/被踢事件,查 `conv_event` 的 `target_uid` 补人逻辑:只按成员表算,
   当事人永远收不到「你已被移出群聊」。
3. 单聊收件人从 `conv_id` 解析,不查 `conv_member`;伪造单聊 conv_id 只会让发送者
   自己被拒。
4. 推送不排除发送者:发送者其他端也应收到,当前端重复由 `(conv, seq)` 去重。

#### seq 跳号 / 长时间不前进

1. sequencer 日志是否有 `raw offset gap`;有则说明 raw 被截断或 topic 重建,按数据
   丢失级处理。
2. 检查 `seq_ckpt.raw_offset` 是否长时间落后 raw 末尾;超过保留期一半,重启可能
   从旧检查点恢复。
3. 快照是否持续失败:`linkx_sequencer_snapshot_failures_total`。
4. 不要直接重启 sequencer;先确认检查点与当前归属分区,必要时升级到
   [定序运维与恢复](../reference/sequencer/operations.md)。

### 3. 八条高频根因

| 规则 | 违反后的表现 |
|---|---|
| 校验必须在分配 seq 之前 | 先写 raw 再拒绝,会话流留下永远等不到的序号 |
| 三个消费者必须三个消费组 | 抢分区,store / pusher 各缺一半,不报错 |
| `AtStart` 与 `AtEnd` 不能互换 | pusher 重启重推整个 topic 历史,全网重复帧 |
| 推送可能早于落库 | 收到推送立刻拉历史会少一条;补缺口要再确认 |
| 帧预算截断方向跟翻页方向走 | BACKWARD 砍掉最新页,某段 seq 永久取不到 |
| presence 是旁路索引,不是门禁 | Redis 抖动时拒绝认证,把缓存故障放大成全站登录失败 |
| 推送按 uid 寻址,不按 sid 直投 | 打到 TTL 内的死会话,推送失败 |
| `conv_event` 收件人补 actor / target | 被踢的人收不到事件,客户端一直显示该群 |

前三条是架构级的,改错会静默丢数据;后五条多在部署/改动后出现。排障时把「最近
改了什么」与这张表对照。

### 4. 重启与关停注意

- **gateway**:先 `GracefulStop` 推送端口,再排空长连接;反过来会凭空制造一批
  `offline`。
- **core**:停 gRPC → 等在途请求 → 停 sequencer(最终快照)→ 关 ingress。
- **store / pusher**:直接 cancel 安全;未提交批次下次重放,store 靠主键幂等,
  pusher 靠客户端 `(conv, seq)` 去重。
- **sequencer**:不要随手重启;确认 `instance_id`、检查点与分区归属,避免僵尸实例
  与重复分配。

### 5. 数据修复边界

- `store` 永久错误、`outbox` 死信、`pusher` 放弃都意味着某段数据可能缺失。先修根因,
  再按 `conv` / `seq` / `cmid` 人工补。
- 不要通过「重放整个 topic」修少量缺失:会放大重复与推送风暴。store 主键幂等能挡住
  一部分,但 pusher 会重推。
- `conv_msg` 是历史事实来源;推送漏了不需要补推,客户端重连拉历史即可。

### 6. 验证边界

已测:`go test -race ./...`;两种形态各跑同一套 52 条 e2e;多网关 + 崩溃 16 条;
rebalance 18 条;归档 25 条;关键路径做过反向验证。未测:Kafka / PG 持续数分钟
不可用、1k/10k 成员单群扇出压测。遇到这两类故障,先按保守方案降级并记录,不要
假设已有测试覆盖。

## 验证

- 恢复判据:目标会话端到端可收发;store 追平(`stored_ts - ts` 回到基线);
  sequencer lag 下降;`dead` / `permanent_errors` 不再增长;`offline` 回落到常态。
- 复盘时把根因对回上面八条规则;若新增了规则,补进本表与对应 reference。
- 告警阈值与指标定义见 [告警手册](alerts.md) 与
  [可观测性](../reference/runtime/observability.md)。

## 相关

- [告警手册](alerts.md)
- [可观测性](../reference/runtime/observability.md)
- [部署形态与端口](../reference/runtime/deployment.md)
- [端到端验证](e2e.md)
