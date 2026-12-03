---
id: messaging-pushing
title: 下行推送
type: reference
status: active
area: pusher
owners: shen
updated: 2026-12-04
related: message-lifecycle, messaging-offline-push, adr-0004-push-tier1
---

# 下行推送

> TL;DR:pusher 从 `kafka-seq` 算收件人、查 presence、按网关批量推。同一 conv
> 串行保序,不同 conv 并行(`BatchConcurrency=8`)。推送是尽力而为,可靠补齐靠
> `(conv, seq)` 持久化 + 客户端游标补拉。大群当前只做档 1。

> 适用:改收件人、在线路由、推送预算或群规模策略 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

| 项 | 决定 |
|---|---|
| 当前策略 | **只做档 1**:全量查 presence + `routes` 并发 + 同 poll 攒批 + 批内按 conv 并行 |
| 收件人 | 单聊从 `conv_id` 解析;群聊查 `conv_member WHERE conv_id=? AND state=1` |
| presence | 按 uid 查 Redis `online:<uid>`,不是订阅表;成员关系就是订阅 |
| 批内并行 | 不同 conv 并行,同 conv 串行;`BatchConcurrency` 默认 8 |
| 重试预算 | 路由失败 `retry_budget` 默认 2m;推送阶段 `push_budget` 默认 30s |
| 失败语义 | 推送失败只计数、不回滚;消息仍在 `conv_msg`,客户端重连补拉 |
| 档 2–4 | **暂不实施**;触发条件见下,不满足时做索引是负收益 |
| 扩展手段 | **Redis 分片**,不是在线索引。presence key 按 uid 哈希,天然分散 |

## 细节与证据

### 收件人怎么算

| 会话类型 | 来源 | 代价 |
|---|---|---|
| 单聊 `p:a:b` | 直接从 `conv_id` 解析 | 零查询 |
| 群聊 | `conv_member WHERE conv_id=? AND state=1` | 一次索引扫描(有成员缓存) |

单聊不落 `conv` 表,判定类型不需要查库;伪造别人的单聊 `conv_id` 只会让发送者自己被
`Rules` 拒掉。

**会话事件要补两个人。** 退群/被踢之后,事件才通过 outbox → raw → sequencer 到达
pusher,而成员状态在事务里早已改掉。只按成员表算,当事人永远收不到「你已被移出群聊」。
所以 `kind=conv_event` 会把 `actor_uid` 和 `target_uid` 也加入收件人。

**推送不排除发送者。** 他的其他端需要这条消息;当前端会收到重复,按 `(conv, seq)`
去重。为发送者单开一条排除规则,只会让「谁能收到」有两个答案。

### 在线路由

```
online:<uid>   hash
  <sid> → <gateway 地址>     每条连接一个 field,各自有 TTL
```

- 网关在 `OnAuthed` 写、`OnClose` 删;TTL 默认 90s 是崩溃兜底,后台每 30s 续期。
- pusher 查 `online:<uid>` 得到网关集合,按网关分组,每个网关只发一次批量 RPC。
- **按 uid 寻址,不按 sid 直投。** `online` 里的 sid 是注册那一刻的快照;连接断开后
  TTL 还要兜底一段时间,直投可能打到已不存在的会话。按 uid 查 `Registry.Sessions`
  拿到的才是实时视图。
- 设备过滤在网关做:`Registry.Sessions(uid, device)` 拿本机连接,`Device` 为空推所有端。
- **presence 是旁路索引,不是门禁。** 查询失败不拒绝发送,也不把「不知道」当成离线;
  整批路由按失败重试(见下)。Redis 持续不可用只会延迟推送,消息仍在会话流里。
- `gateway_addr` 必须是 pusher 可达的 gRPC 地址,端口等于 `grpc_listen`;填
  `127.0.0.1` 会让推送打回自己,填 `0.0.0.0` 会拨到不存在的目标。

存在的窗口:网关崩溃后,TTL 内推送还会打到它。那段时间的推送失败,客户端重连后按
seq 拉历史补齐。

### 攒批与并行

`DeliverBatch` 把一次 poll 内同一 conv 的连续用户消息合成一批,共享一次收件人解析和
presence 查询。它不需要时间窗口:一次 poll 天然就是一批,稳态下每批约 2 条,积压时
可达数百条,摊薄效果显著。

三条约束:

1. **同一会话**:不同会话的收件人不同,合并会推错人。
2. **不含 `conv_event`**:事件会失效成员缓存,事件前后的收件人可能不同,必须切断。
3. **按 seq 升序推**:同一会话的消息不能跨消息并发,否则客户端乱序。

调用方违反前两条时退回逐条处理 —— 正确但慢,不会推错人。

批内处理按 conv 分组、组间并行、组内串行,`BatchConcurrency` 默认 8。不同会话没有
顺序依赖;同 conv 仍由「分区 + 组内串行」保证顺序。offset 仍是整批 barrier 之后的
单点提交,不能按 conv 跳着提交。单群吞吐上限仍是该群自己的串行处理速度,但一个实例
不再被单个大群堵死。

### 重试与预算

| 失败点 | 处置 |
|---|---|
| 查成员 / 查在线失败 | 不提交 offset,内存里退避重试同一批(100ms 起翻倍,封顶 5s) |
| 超过 `retry_budget`(默认 2m) | 放弃这批并提交,计入 `dead` |
| 某个网关推送失败 | 只计数,继续;其他网关已收到,重试整条只会重复推送 |
| 单次 Push RPC 超过 `push_timeout`(默认 3s) | 按网关失败计数 |
| 推送阶段累计超过 `push_budget`(默认 30s) | 放弃本批剩余推送并提交,计入 `push_budget_exhausted` |

不放弃的话,一个卡住的分区会一直拖住后面的消息。franz-go 没有 `max.poll.interval`,
不会被踢出消费组,所以没有「系统帮你恢复」的兜底,只能靠预算止损。

`RouteTimeout` 默认 5s,覆盖「查成员 + 查在线」;`PushTimeout` 只覆盖网关把帧塞进
连接队列,不等待客户端收到。`MaxPollRecords` 默认 500,给单批耗时一个上界。

**消费位置是 `AtEnd`,不是 store 的 `AtStart`。** store 消费数据,历史必须补齐;
pusher 消费动作,把历史重推一遍等于给每个在线用户发一堆重复帧。

### 失败语义

| 情况 | 表现 | 处置 |
|---|---|---|
| 单条连接写失败(慢消费者/正在关闭) | 计入 `failed`,RPC 仍成功 | 不重试;连接大概率马上断,重连后拉历史 |
| presence 说在线、本机没有 | 计入 `offline` | 观测信号,不是控制流;持续偏高说明 TTL 太长或网关刚崩过 |
| payload 超 codec 上限 | `InvalidArgument` | 上游 bug,预检掉 |
| 网关整体不可达 | gRPC error | 退避重试;重复推送安全,客户端按 `(conv, seq)` 去重 |

推送是尽力而为:可靠投递由 `(conv, seq)` 的持久化 + 客户端重连拉历史保证,不靠这条
通路。所以没有「推送失败 → 重试 → 还是失败」的升级路径。

### 顺序

同一 conv 的全部记录(用户消息 + 会话事件)落同一个 `kafka-seq` 分区,由同一个 pusher
实例按 offset 串行处理。批内并行只发生在不同 conv 之间;同一 conv 的消息仍按 seq 升序
推送。`Push` 内部串行处理 uids,但不保证与另一次 `Push` 之间的顺序 —— 所以同一会话
不能并发调用 `Push`。

### 大群:只做档 1

产品预期的群规模上限约 **1 万人**(2026-11-18 确认)。实测一万人群、1000 在线、单 Redis:
串行 18.3ms/条,`routes` 并发后 **8.9ms/条**;三万人按线性外推约 27ms,仍在单条 50ms
预算内。

档 2 的 `conv_online` 索引能把 presence 降到 0.53ms,省下约 8.4ms,但代价是
`conv.member_count` 迁移、`user_convs` 物化视图、跨阈值迁移、索引读写与 TTL 续期、
网关连接路径多一次 Redis 往返,以及各自的一致性测试。**用容量模型看,单条 9ms 意味着
单 Redis 每秒约 110 条万人群消息;这时该加 Redis 分片,而不是加索引。分片省的是时间,
索引省的是 CPU,而 CPU 可以买,一致性复杂度买不到。**

档 2 以上保留为预案,任意一条触发才重新评估:

1. 群规模上限超过 **3 万**(全量查约 27ms,单 Redis 只能同时撑 3–4 个活跃群)。
2. 单条消息的 presence 耗时持续超过 **20ms**(50ms 预算的 40%)。
3. Redis CPU 持续超过 **60%**,且集群分片数已逼近运维上限。

档 3(推信号 + SDK 拉)能再把出站带宽降两个数量级,但多一个 RTT,只在档 2 的触发
条件成立且 SDK 支持增量拉取时才考虑。档 4(完全不推)还依赖 `dialogs` 支撑未读数。
完整决策见 [ADR 0004](../../adr/0004-push-tier1.md)。

SDK 的游标补拉不属于任何一档,是推送语义本身的一部分:推送可能丢,客户端按
`last_seq` 调 `List(FORWARD)` 补齐;收到推送 `seq <= last_seq` 丢弃,`> last_seq+1`
先补缺口。

### 配置与指标

| 配置键 | 默认 | 作用 |
|---|---|---|
| `lookup_batch` | 500 | 一次 Redis pipeline 查多少 uid |
| `lookup_concurrency` | 4 | 同时查几片 presence;4 路已饱和,再加只增加调度 |
| `push_timeout` | 3s | 单次网关 Push RPC 超时 |
| `route_timeout` | 5s | 查成员 + 查在线的总预算 |
| `retry_budget` | 2m | 路由失败重试总时限 |
| `push_budget` | 30s | 推送阶段(含重试)总时限 |
| `max_poll_records` | 500 | 单次 poll 上限 |

关键指标:`linkx_pusher_dead_total`(路由预算耗尽,必须告警)、
`linkx_pusher_push_budget_exhausted_total`、`linkx_pusher_offline_total`、
`linkx_pusher_no_route_total`、`linkx_pusher_offline_events_total`、
`linkx_pusher_stage_seconds{stage=recipients|routes|push|total}`。

## 怎么验证

- `go test ./internal/pusher/...`:收件人、批内并行、重试预算、离线事件。
- `e2e -multi`:多网关与崩溃场景;`e2e -rebalance`:消费组扩缩容。
- `e2e -offline`:收件人离线时事件出现在 NATS。
- 压测基线与阶段耗时看 [压测方法与基线](../runtime/bench-method.md);
  单群规模策略见 [ADR 0004](../../adr/0004-push-tier1.md)。
- 改收件人规则必须同时看 `internal/pusher/pusher.go:recipients` 与其测试,
  「推送不排除发送者」是有意的。

## 相关

- [一条消息的一生](../../overview/message-lifecycle.md)
- [离线触达契约](offline-push.md)
- [ADR 0004:大群推送只做档 1](../../adr/0004-push-tier1.md)
- [kind 注册表](kinds.md)
