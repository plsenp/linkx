# linkx 交接文档

写给接手整个项目的人。README 讲「它由什么组成」，这里讲「一条消息怎么流过去、
哪几处会咬人、现在到哪一步、下一步该动哪」。

最后更新:2026-12-03(代码与数据以 HEAD `74519dd` 为基线;最近一轮交接见
[`docs/handover-2026-12.md`](docs/handover-2026-12.md))

---

## 1. 三十秒判断这是什么

IM / 游戏向的长连接消息链路。一条消息从客户端进来，经过接入、校验、定序、
落库、推送五道，最后到收件人的连接上。

```
客户端 ──WS/裸TCP──> gateway ──gRPC──> core
                                        ├─ ingress    校验 → 写 raw
                                        ├─ sequencer  raw → kafka-seq
                                        ├─ store      kafka-seq → conv_msg
                                        ├─ history    conv_msg → 客户端
                                        └─ pusher     kafka-seq → 扇出

pusher ──> Redis(谁在线、在哪台网关) ──> 按网关分组 ──> gateway ──> 客户端
```

规模（写作时的快照，会随迭代漂移，以 `git log` 与代码为准）：193 个 commit，
约 2.5 万行非测试 Go，570 个 Test 函数（根模块 `go test ./...` 口径，含 e2e），15 张 PG 业务表（另加
`schema_migrations` 与 `conv_msg` 分区模板），2 个 Kafka topic。

**它已经能跑。** 两种部署形态都拼起来跑过端到端验证（同一套 52 条断言，
见 `e2e/`）：形态 A 两个进程（gateway + core，store/pusher 内嵌），形态 B
五个进程（gateway / ingress / sequencer / store / pusher）。另有两个专项
套件：多网关 + 崩溃（`-multi`，16 条断言）—— 双网关路由、网关 `kill -9`
与重启后推送恢复，顺带抓出并修掉了 pushclient 的退避窗口缺陷；rebalance
（`-rebalance`，18 条断言）—— 消费组扩缩容、`kill -9` 后的分区交接与
交接窗口零丢失。仍没验的（长时间故障注入）见第 10 节。

---

## 2. 现在到哪一步

| 模块 | 状态 | 差什么 |
|---|---|---|
| `gateway/` | 可用 | — |
| `presence/` | 可用 | — |
| `ingress/` | 可用 | 后台撤回限 90 天(热窗口),更早的归档消息撤不了 |
| `ingress/` 的 `SendAsService` | 可用 | bot 与通话记录在用;编辑不做(用撤回 + 重发替代) |
| `conv/` | 可用 | `actor_uid` 仍由调用方自报(令牌只证明调用方是谁) |
| `internal/caller/` | 可用 | 只有令牌,没有 mTLS;只覆盖 gRPC 面 |
| `sequencer/` | 可用 | — |
| `store/` + `history/` | 可用 | — |
| `read/`（已读位置与会话列表） | 可用 | 会话列表只有群;单聊已读回执经 NATS 实时推送给对方,群聊不推,`GetReads` 是丢包兜底 |
| `archive/`（冷读 + GC） | 可用 | — |
| `pusher/` + `pushclient/` | 可用 | — |
| `bizevent/`（业务消费组） | 可用 | — |
| `cmd/*` | 可用 | — |
| `sdk/rust` + `sdk/dart` + `sdk/flutter` | 可用 | C ABI/Dart 包/Android 真机已联调;iOS/macOS 构建、AAR/XCFramework、isolate pump 未做 |
| `e2e/` | 可用 | 每日定时 + 手动触发，不在每个 PR 的必跑路径 |

两条概括：

1. **形态 A 是两个进程**（gateway + core）。pusher 内嵌在 core 里
   (`pusher.enabled`,默认开),代价是 core 必须配 `redis.addr` —— 缺了
   启动直接失败,而不是静默不推。
2. **形态 B 是五个进程**（ingress / sequencer / store / pusher / gateway）,
   两种形态都已经各自跑过同一套端到端断言。gateway 的 `core_addr` 指向
   ingress 进程 —— Send / 历史 / 会话管理 / 已读 / 用户资料等服务都在它上面,
   这是网关唯一要连的下游地址。迁移时 store / pusher 沿用相同消费组,offset
   与检查点天然连续,切换期间的消息不会漏。

---

## 3. 三十分钟上手路径

按这个顺序读，不要从 `internal/gateway/handler.go` 第一行开始：

1. **`README.md` 的「协议」和「业务规则」两节**。先知道帧长什么样、校验有哪五条。
2. **`proto/linkx/gateway/v1/gateway.proto`**（约 200 行）。整个系统的词汇表：
   Cmd、ErrorCode、SendRequest、Push。看完这个再读任何 Go 代码都不迷路。
3. **`internal/gateway/handler.go`** 的 `OnFrame` → `handleSend` → `handleHistory`。
   只看一个问题：**它把什么交给下游、把什么留在自己这里**。
4. **`internal/ingress/service.go` 的 `Send`**（校验）和 **`internal/ingress/ingress.go` 的 `Send`**
   （写 raw + 等 seq）。这是全系统唯一一个「完整用例」，其余模块都是它的上游或下游。
5. **`internal/ingress/rules.go`**。五条规则的顺序有理由，注释里写了。
6. **`internal/conv/conv.go` + `internal/conv/store.go`**。状态长什么样、谁能写。
7. **`docs/sequencer-handover.md`**。定序是唯一一个有独立交接文档的模块，
   因为它是唯一一个「改错了会静默丢数据」的模块。
8. **`internal/pusher/pusher.go`** 的 `Deliver`。收件人怎么算，二十行看完。
9. **`internal/store/store.go`** 的 `Insert` 和 `internal/history/service.go` 的 `List`。

`seqmsg/`、`deliver/`、`pushclient/`、`ingressclient/`、`historyclient/` 都是
薄封装，最后扫一眼即可。

---

## 4. 一条消息的一生

```
① 客户端 CMD_SEND
     │  帧头 seq = 客户端自己递增的请求号，与消息 seq 无关
     ▼
② internal/gateway/handler.go:handleSend
     │  认证态检查 / payload 上限 / 解析 SendRequest / 填 uid
     ▼
③ ingressclient → gRPC IngressService.Send   (core:9090)
     │
     ▼
④ ingress.Service.Send（校验）→ ingress.Ingress.Send（投递）
     │  a. 参数校验（uid / conv / cmid 非空；网关也校验过，这里再挡一次）
     │  b. Rules.Check：封禁 → 单聊参与方 → 群存在 → 在群 → 未禁言
     │  c. 注册 NATS 回复等待（通配订阅在构造时就建好了）
     │  d. ProduceSync 写 raw（key = conv_id；headers: sender / cmid / reply）
     │  e. 等 NATS 回 seq（send_timeout，默认 5s）
     │  f. 回 SendResponse{seq}；业务拒绝走 SendResponse.error，传输故障走 gRPC status
     ▼
⑤ sequencer（每分区一个 worker，单线程）
     │  按 (conv, sender, cmid) 去重 → 分配会话内 seq → 写 kafka-seq
     │  headers 再加 seq / ts / raw_off
     ▼
⑥ 分叉：两个独立消费者并行读同一个 kafka-seq
     │  形态 A 里都在 core 进程内；形态 B 里各自独立进程
     │  消费组必须不同（见 7.2）
     │
     ├─ store   (AtStart) → conv_msg，ON CONFLICT DO NOTHING
     └─ pusher  (AtEnd)   → 算收件人 → presence.Lookups(uids)
                            → 按网关分组 → GatewayPushService.Push
     ▼
⑦ internal/gateway/push.go
     │  Registry.Sessions(uid, device) 收齐本地连接
     │  一次 gwx.Broadcast（按 codec 分组，整组只编码一次）
     ▼
⑧ 客户端 CMD_PUSH，按 (conv, seq) 去重排序
```

三条旁路：

| 旁路 | 入口 | 路径 |
|---|---|---|
| 状态变更 | `ConvService.*` | 一个 PG 事务（改状态 + 写 outbox）→ 提交后 `relay.DeliverPending(conv)` 同步写 raw → 失败留给 relay 每秒扫 |
| 拉历史 | `CMD_HISTORY` | gateway 填 uid → `HistoryService.List` → `conv.CanAccess` → `store.LoadRange/LoadAfter` → gateway 按帧预算截断 |
| 在线状态 | gwx 钩子 | `OnAuthed` → `HSET online:<uid> sid=gw` + `HEXPIRE`；`OnClose` → `HDEL`；后台每 30s 续期 |

**④ 和 ⑤ 之间有个容易忽略的点**：客户端拿到 ack 时，消息只是「定了序」。
落库和推送是 ⑥ 里两个独立的消费者，可能都还没发生。这不是 bug，是异步链路的
固有性质，第 7 节第 4 条展开。

**`kind` 不能由客户端自报**。gateway 的 `SendRequest` 没有这个字段。
`conv_event` 只由 `conv.Relay` 写；`revoke` / `card_update` 分别由 ingress 的
`Revoke`/`AdminRevoke` 与 `UpdateCardState` 在服务端构造。这是有意的：否则
客户端就能伪造事件往消息流里注入「X 退群了」或「这条被撤回了」。完整列表见
`docs/kinds.md`。

---

## 5. 每份状态只有一个写入方

这是整个项目最重要的心智模型。任何一种状态只有一个写入方，跨过它去写就会
出现「校验读到的」和「变更提交的」不是同一份数据，而这类不一致只会在线上以
「退群后还能发消息」的形式出现。

| 状态 | 存在哪 | 唯一写入方 | 读者 |
|---|---|---|---|
| 会话状态（成员 / 角色 / 禁言 / 封禁 / 解散） | PG `conv` `conv_member` `user_ban` | `conv.Store` | `ingress.Rules`、`history`、`pusher` |
| 会话 seq + 去重表 | PG `conv_seq` `seq_ckpt` `seq_dedup_seg` | `sequencer/adapter/pgstore` | 只有 sequencer 自己 |
| 在线状态 | Redis `online:<uid>` | `presence.Registry`（gateway 进程） | `presence.Reader`（core 内嵌的 pusher，或形态 B 的 cmd/pusher） |
| 消息历史 | PG `conv_msg` | `store` 消费者写入；`archive.Writer` 只删除“已搬去对象存储”的行（搬移，不是覆盖） | `history` |
| 待投递事件 | PG `conv_outbox` | `conv.Store`（写）/ `conv.Relay`（标记 sent） | `conv.Relay` |

**`conv_msg` 的主键就是幂等键**。`(conv_id, seq)`，重复消费撞主键直接跳过。
所以 store 的 offset 可以「写完再提交」，提交失败就重放，不需要额外的去重表。

**`conv_outbox` 是唯一有两个写入方的表**，但它们写的不是同一批列：
`conv.Store` 插入行，`conv.Relay` 只改 `sent_ts` / `seq` / `attempts` /
`last_error` / `next_attempt_ts` / `dead_ts`。失败会写退避时间，超过
`MaxAttempts`（默认 10）写 `dead_ts` 进死信。这不算破例——事件的内容写一次
就不变，状态迁移是单向的。

**`conv_outbox` 的 cmid 由 outbox id 派生**（`evt-<id>`），不是随机值。重投
产生同一个 cmid，sequencer 去重后拿回同一个 seq。

---

## 6. 部署形态与端口

| | 形态 A（小规模） | 形态 B（大规模） |
|---|---|---|
| gateway | 独立进程 | 独立进程 |
| ingress / sequencer / conv / history / store / pusher | 一个 `core` 进程 | 各自独立 |
| 对网关的入口面（Send / 历史 / 会话管理） | `core` 里 | `cmd/ingress` |
| sequencer | `core` 里 | `cmd/sequencer` |
| store 消费者 | `core` 里（`store.enabled`） | `cmd/store` |
| pusher | `core` 里（`pusher.enabled`） | `cmd/pusher` |

**打包不减中间件**。形态 A 仍然要 Kafka + PG + NATS + Redis。少的是进程数，
不是依赖；模块之间仍然走 Kafka 和 NATS，不做内存直连 —— 否则 A 和 B 的行为会分叉。

**core 多了一条硬依赖**：pusher 默认开启，要读 Redis 的在线状态，
所以 `redis.addr` 缺失时 core 拒绝启动。不推送的部署显式置
`pusher.enabled = false`，Redis 就不是必需的。

**gateway 在两种形态下零配置差异**。`core_addr` 指向 core 或 ingress 进程,
两者都监听 9090、提供同样的入口面 gRPC 服务 —— 形态切换只动 core 侧。

端口分配：

| 进程 | 端口 | 用途 |
|---|---|---|
| `cmd/core` | 9090 | gRPC：IngressService + ConvService + HistoryService + ReadService + ProfileService |
| `cmd/ingress` | 9090 | 同上，形态 B 的入口面，与 core 二选一 |
| `cmd/core` `cmd/ingress` | 9290 | AdminService（只读管理查询；配了 `admin_listen` 才启动） |
| `cmd/core` `cmd/ingress` | 9095 | 冷读导出下载 HTTP（配了对象存储与 `cold_http.addr` 才启动） |
| `cmd/gateway` | 8080 | 长连接（对客户端） |
| `cmd/gateway` | 9091 | GatewayPushService（对 pusher） |
| `cmd/media` | 8200 | 媒体上传/下载 HTTP |
| `cmd/sequencer` `cmd/store` `cmd/pusher` `cmd/archiver` | 无 | 纯消费者/批处理，只出不进 |
| 各进程（配了 `obs.metrics.listen` 时） | 59701–59708 | /metrics、/healthz、/readyz |

`e2e/` 里中间件的端口全在 5xxxx 段（PG 55432 / Redis 56379 / NATS 54222 /
Kafka 57909），避免和本机 dev 服务撞。

三个消费组，**必须不同**：`linkx-sequencer` / `linkx-store` / `linkx-pusher`。

两个 Kafka topic，**分区数必须相同**（64）：`raw`（`message.timestamp.type=LogAppendTime`，
`cleanup.policy=delete`）、`kafka-seq`。

---

## 7. 八条容易被踩的规则

按「被咬的概率」排序。前三条是架构级的，改错会静默丢数据。

### 7.1 校验必须在分配 seq 之前

sequencer 的核心不变量是「输出只依赖 raw 记录」。如果它在分配 seq 前查群成员，
崩溃重放时成员关系可能已经变了，同一条 raw 会被判成不同结果，seq 会断。

所以判定必须发生在**写 raw 之前**。这就是 `ingress.Service.Send` 先
`Rules.Check` 再写 raw 的原因。任何「先写进去，后面再拒」的改动都会在会话流里
留下客户端永远等不到的序号。

→ `internal/ingress/ingress.go`、`docs/sequencer-handover.md` 第 3 节

### 7.2 三个消费者必须是三个消费组

store、pusher、sequencer 都在读 Kafka。共用一个消费组会让它们互相抢分区：
store 拿到一半、pusher 拿到另一半，两边都缺数据，而且不报错。

core 已经在内嵌两消费者时做启动校验（`wire.ValidateConsumerGroups`，同组直接
启动失败）；形态 B 两者在不同进程，单进程看不到对方，只能靠部署模板与 `e2e/`
保证。

→ 各 `cmd` 的 `consumer_group` 默认值

### 7.3 `AtStart` 和 `AtEnd` 不能互换

| 消费者 | 起点 | 理由 |
|---|---|---|
| store | `AtStart` | 消费的是**数据**，历史必须补齐 |
| pusher | `AtEnd` | 消费的是**动作**，重推历史等于给每个在线用户发一堆重复帧 |

把 pusher 改成 `AtStart`，重启一次就会给全网在线用户重发整个 topic 的历史。

→ `internal/store/consumer.go`、`internal/pusher/consumer.go`

### 7.4 推送可能早于落库

store 和 pusher 是并行读同一个 topic 的两个消费者。客户端收到推送时，那条消息
不一定已经在 `conv_msg` 里。

这个性质第一次端到端就暴露了：收到推送后立刻拉历史，少一条。

**推论**：补缺口（FORWARD）时「拉一次就断定没漏」是错的。正确做法是再确认一次，
或者等自己的最大 seq 被历史追上。`e2e/client.go` 的 `historyUntil` 就是这个模式。

→ `e2e/README.md` 最后一节

### 7.5 帧预算的截断方向必须跟翻页方向走

这个已经错过一次，端到端才抓到。

网关把历史结果塞进一帧（默认 64KB）时要截断。原来一律从尾部砍（升序后即更大的
seq），但 BACKWARD 翻页是**往回翻**的：

> 客户端请求 limit=10，现实装不下 10 条，网关返回 [8..16] + has_more。
> 客户端拿这一页最小的 seq=8 继续翻，拿到 [1..7]。**seq 17 从此再也拿不到** ——
> 它比客户端手里的最小值大，而 BACKWARD 只往前取。

正确做法：BACKWARD 保留最新的（砍掉更早的），FORWARD 保留最旧的。

单测抓不到这个，因为 fake 的 History 直接给一段静态消息，不涉及「翻完之后还能
不能拿到」——那是网关和客户端两个模块的交互。改这里必须跑 `e2e/`。

→ `internal/gateway/handler.go:clipHistory`

### 7.6 presence 是旁路索引，不是门禁

在线状态只决定「推送往哪发」，不决定「能不能连上来」。

| 情况 | 正确处置 |
|---|---|
| 认证时 Redis 抖动 | **放行**，打 Warn，条目留本地账本等续期补写 |
| 注销时 Redis 抖动 | 打 Warn，等 TTL；本地账本必须立刻删，否则会把死连接续成活的 |
| Redis < 7.4（无 `HEXPIRE`） | **启动失败**。能力缺失，重试不会变好 |
| 启动时 `NewClient` 失败 | **默认降级**：Warn，本实例不参与在线状态，需重启恢复；`redis.require_on_start=true` 才拒绝启动 |
| 启动探针 `Check` 非版本错误 | Warn，后续操作自动重试（client 已建立） |

反过来做（Redis 抖动就拒绝认证）会把一次 Redis 重启放大成全站登录失败。

→ `internal/presence/presence.go`、`docs/style.md` 的「旁路索引坏了要降级」

### 7.7 推送按 uid 寻址，不按 sid 直投

`online:<uid>` 的 field 是 sid、值是网关地址，看着能直投。不行：那是注册那一刻
的快照。连接断了 TTL 还要兜底 90s，这期间直投会打到死会话上。

按 uid 查 `Registry.Sessions(uid, device)` 拿到的是实时视图，代价是一次分片锁下
的 map 查找。

→ `internal/gateway/push.go`

### 7.8 `conv_event` 的收件人要补 actor 和 target

退群 / 被踢之后，那条事件才通过 outbox → raw → sequencer 走到 pusher，而成员状态
在事务里早就改了。只按成员表算的话，**当事人永远收不到「你已被移出群聊」**，
客户端会一直显示那个群。

所以 `kind=conv_event` 的消息要把 `actor_uid` 和 `target_uid` 补进收件人。
这是实现 pusher 时才发现的缺陷。

→ `internal/pusher/pusher.go:recipients`

---

## 8. 改代码的检查清单

- [ ] **改了 `.proto`？** 跑 `make proto`，提交 `.pb.go`（生成物入库），两端都改。
- [ ] **加了 Kafka header？** 三处一起改：`internal/sequencer/types.go` 常量、写入方
      （`ingress` 或 `conv/relay`）、`seqmsg.Parse`。漏一处不报错，只丢字段。
- [ ] **改了收件人规则？** `internal/pusher/pusher.go:recipients` + 对应测试。
      「推送不排除发送者」是有意的，别顺手加上。
- [ ] **改了分页或截断？** `internal/history/service.go` + `internal/gateway/handler.go:clipHistory`，
      两个方向都要想一遍，然后跑 `e2e/`。
- [ ] **改了在线状态？** 写端是 `cmd/gateway`，读端是 `cmd/pusher`，两端靠
      Redis 的 `key_prefix` / `db` 对齐。改了 key 格式要同时改两边，
      而且**必须同一个库**——不然表现为「推送永远找不到人」，没有报错。
- [ ] **改了状态语义？** 写入方只能是 `conv.Store`。跨过它直接 UPDATE 会破坏
      「校验读到的 = 变更提交的」。
- [ ] **动了 sequencer？** 先读 `docs/sequencer-handover.md` 第 6 节的检查清单。
- [ ] **改了消费逻辑？** 确认消费组没和别的消费者撞上。

---

## 9. 运维手册

### 起一套本地环境

见 `e2e/README.md`。一句话版：`docker compose up -d` → 编译 + `./reset.sh --keep`
建表和 topic → 起服务 → `./bin/e2e`。两种形态同一套断言:

- 形态 A:两个终端(core 内嵌 store/pusher + gateway);
- 形态 B:五个终端(ingress + sequencer + store + pusher + gateway,
  gateway 的 core_addr 指向 ingress,配置在 e2e/ 下现成)。

**重跑必须 `reset.sh`**。`conv_id` 和 `uid` 是写死的，上一次留下的群成员关系会让
下一次断言失去意义。而且清库之后 sequencer 会从 raw offset 0 重新消费，
旧的 raw 记录会被当成新消息重新分配 seq —— 所以它连 topic 一起重建。

### 必看告警

| 指标 / 巡检 | 阈值 | 含义 |
|---|---|---|
| `linkx_kafka_consumer_lag_group{group="linkx-sequencer"}` | 持续 > 1 分钟 | sequencer 卡住，查 worker 是否已 fatal |
| SQL：`seq_ckpt.raw_offset` 落后 raw 末尾 | > 保留期一半 | 快照长期失败，重启会丢数据 |
| `linkx_store_invalid_total` | 增长 | 上游漏写 header，或客户端发了畸形数据 |
| `linkx_store_duplicates_total` | 异常升高 | offset 提交失败重放，或 rebalance 抖动 |
| `linkx_store_insert_permanent_errors_total` / `Dead` | > 0 | 永久错误被跳过，**数据已缺失**，需人工补 |
| `linkx_pusher_dead_total` | > 0 | 有批次超过 `retry_budget` 被放弃。消息仍在 `conv_msg`，但推送漏了 |
| `linkx_pusher_offline_total` | 持续偏高 | presence 脏了：TTL 太长，或有网关刚崩过 |
| `linkx_gateway_failed_total` / `linkx_gateway_push_slow_failed_total` | 持续偏高 | 慢消费者，或连接正在批量关闭 |
| `linkx_outbox_dead_total` | > 0 | 事件重试超限进入死信，需人工补投 |

### 症状 → 排查顺序

- **客户端一直收不到 ack**：raw 有没有积压 → sequencer 在不在消费 → NATS reply
  有没有回。NATS 只是加速通道，丢了客户端会重试并命中去重拿回原 seq。
- **ack 有，历史没有**：`store.enabled` 是不是被关了 → store 消费组是不是和
  sequencer 撞了 → 消费是不是追上了（看 `stored_ts - ts`）。
- **有推送没历史 / 有历史没推送**：两个独立消费者，分别查，别当同一个问题。
- **推送全是 offline**：gateway 的 `gateway_addr` 是不是 pusher 能拨到的地址、
  端口是不是等于 `grpc_listen`、两端 Redis 的 `addr/db/key_prefix` 是不是同一套。
- **群里有个人收不到**：`conv_member.state` 是不是 2/3；如果是退群/被踢事件，
  看 `conv_event` 的 `target_uid` 补人逻辑。
- **seq 跳号**：先看 sequencer 有没有报 `raw offset gap`。那是 raw 被截断或 topic
  重建的信号，属于数据丢失级。

### 关停顺序（重要）

- **core**：先停 gRPC（不再接新消息）→ 等在途请求 → 停 sequencer（做最终快照）
  → 关 ingress 与连接。
- **gateway**：先 `GracefulStop` 推送端口，再排空长连接。反过来会让排空期间每次
  `Push` 都把 uid 记成 `offline`，监控凭空多出一批「presence 脏了」。
- **cmd/store**：纯消费者。cancel 之后未提交的那批下次启动重放，主键去重兜住。

---

## 10. 验证边界：测过什么，什么没测

### 测过的

- `go test -race ./...` 全绿，570 个 Test 函数（根模块口径，含需要 Redis/PG 的环境变量开关用例）。
- **端到端两种形态都跑通过**（`e2e/`，同一套 52 条断言）：建群、事件 seq 先于
  消息、双向推送、历史、权限拒绝、单聊、cmid 幂等、FORWARD 补缺口、连续发
  10 条 seq 无空洞、分页翻到头、帧预算截断。
  - 形态 A（core 内嵌 store/pusher + gateway，两进程）全绿；core 关停时输出
    pusher 统计：22 收件人全部送达，0 failed / 0 offline / 0 dead。
  - 形态 B（ingress / sequencer / store / pusher / gateway，五进程）同一套
    断言全绿 —— 跨进程的 NATS 回 seq、独立消费、Redis 在线路由都在真实
    进程边界上验过。五个进程 SIGTERM 全部干净退出。
- 在线状态手工验过两条：连接关闭后 key 立刻消失（`DBSIZE`=0）；`kill -9` 网关后
  约 12s TTL 兜底清掉。
- **多网关 + 崩溃套件**（`e2e/ -multi`，16 条断言）：双网关拓扑（alice 在 gw1、
  bob 在 gw2，不同 device 名各持一条连接 —— gwx 顶号键是 `(uid, device)`）、
  跨网关单聊推送、gw2 `kill -9` 后 alice 不受影响且 bob 的 presence field 靠
  TTL 兜底、gw2 重启后 bob 重连即恢复收推。这套第一次跑抓出一个真 bug：
  **pushclient 的池化连接把一次网关故障放大成一条远比故障长的投递失败窗口**
  （gRPC 重连退避最长 2 分钟，期间推送白白失败）—— 传输层失败时丢弃池化连接，
  下一条推送全新拨号，丢失窗口收敛为网关真实不可达的那一段。
- **rebalance 套件**（`e2e/ -rebalance`，18 条断言）：消费组扩缩容的
  真实验证 —— pusher/store 扩容后 64 分区对半分割、分割窗口的消息零丢失；
  `kill -9` 后分区交接要跨过 10s session timeout，victim 会话靠
  「kafka-seq offset 差值实测分区归属」选在被 kill 成员名下，交接后消息
  照常送达且全量 FORWARD 连续；SIGTERM 走 LeaveGroup 立即回到单成员。
- 关键路径做过反向验证（把修复去掉，确认测试会红）：device 过滤、uid 去重、
  单聊不走库、presence 分批、事件当事人、截断方向、分页边界、uid 取自连接。

### 没测的（接手后优先补）

| 项 | 为什么重要 |
|---|---|
| **Kafka / PG 长时间不可用** | 只做了 fake 层与短时 `kill -9` 的失败注入；没有持续数分钟的依赖不可用演练 |
| **单会话大群扇出** | pusher 批内按 conv 并行已实现，但 1k/10k 成员的单群串行成本尚未单独压测 |

---

## 11. 待办（按优先级）

1. **`ConvService` 的 `actor_uid` 仍然自报**。调用方身份已经有了（`internal/caller`
   的方法白名单），但「这个调用方能不能代表 uid 1001 操作」还没有答案 —— 令牌只
   证明它是谁，不证明它代表谁。现在是「内网可信 + 白名单收窄」两者的组合，上生产
   前要想清楚。与之对照：`SendAsService` 的 `as_uid` 已经有约束了（`caller.Entry.uid`
   与 `content`），因为那条路径的对错可以静态判定；`actor_uid` 不行，它需要一张
   「谁能代表谁」的表，那是权限系统而不是鉴权。
2. ~~**导出对象与孤儿对象的 GC 还没写**~~ → **已实现**：`archive.Collector`，
   `cmd/archiver -mode=gc`（常驻或 `-once`）。四件事：过期导出产物、过期任务行、
   孤儿对象、悬空索引（索引在、对象没了 → 删行 + 推 floor，让 `older` 变 `EXPIRED`）。
   设计见 [`docs/partitioning.md`](docs/partitioning.md) 第 6.1 节。
3. **大规模群的推送**。设计 v1：[`docs/pushing.md`](docs/pushing.md)。
   **P1（`routes` 并发化）已完成**：一万人群 18.3ms → 8.9ms，默认
   `lookup_concurrency=4`。档 2 以上的索引策略（`conv_online`）**暂缓**——
   2026-11-18 确认群规模上限约 1 万，实测全量查 8.9ms、索引 0.53ms，省下的
   8ms 抵不上 `user_convs` + `member_count` + 跨阈值迁移的复杂度。
   扩展手段是 Redis 分片（presence key 按 uid 哈希，天然分散），不是索引。
   什么时候回来做档 2：群上限超过 3 万 / 单条 presence 超过 20ms /
   Redis CPU 持续超 60% 且分片已到运维上限，三条任一成立。
   另：SDK 的游标补拉契约（`last_seq` + `List(FORWARD)`）不属于任何一档，
   它是推送语义本身的一部分，建议单独排期。
4. ~~**`internal/adminclient` 对仓库外不可用**~~ → **已解决**：管理客户端已移到
   [`sdk/go/adminclient`](sdk/go/adminclient)，独立仓库的 BFF 可直接 import。
5. ~~**pusher 按 conv 分 lane 并行**~~ → **已实现（2026-12）**：批内按 conv
   分组、组间并行（`BatchConcurrency`，默认 8）、组内串行，offset 仍是整批
   barrier 之后单点提交。实测 push p50 730ms → 203ms，吞吐 4.0–5.5k msg/s；
   同会话有序仍由「分组 + 组内串行」保证，单会话大群扇出尚未单独压测。
   见 [`docs/bench.md`](docs/bench.md) 的「pusher conv 级并行」。
6. **2026-12 新增的遗留问题**（群消息 1k/10k 扇出压测、生产多 broker 验证、
   GW-04/SQ-06/PL-05 三个部分完成项）见
   [`docs/handover-2026-12.md`](docs/handover-2026-12.md) §6。

## 11.1 已完成：群成员缓存

`conv.CachedMembers` + `pusher` 的事件驱动失效。支点是「一个 conv 只落一个
kafka-seq 分区、只被一个 pusher 实例按 seq 串行处理」，所以**不需要跨实例
失效**：处理到 `conv_event` 时丢本地条目，就是「此后的消息重新查库」的
分界线。TTL(30s) 只是兜底。详见 `internal/conv/membercache.go` 的包注释。

## 11.2 已完成：`conv_msg` 分区与归档

设计 v3 已全部落地：[`docs/partitioning.md`](docs/partitioning.md)。
热表 `HASH(conv_id)` 64 分区 + 90 天滑动窗口（月对齐封存）；冷数据进 SeaweedFS
（minio-go，每会话每月一个对象，保留 5 年从 `ts` 起算）。普通历史只查热表并返回
`older`（NONE / ARCHIVED / EXPIRED）；冷读是**异步导出**：建任务 → worker 裁剪
归档对象 → 落导出对象 → 客户端走独立 HTTP 端点（`:9095`）下载。

要改这块之前先读那篇文档的「实现时与本文档的差异」一节，有三处和设计稿不一样。

已知但当前接受、不打算改的：

- **重试与状态变更的竞态**：消息已拿到 seq 但 ack 丢了，之后用户退群，他重发同一
  条会被拒绝 —— 而那条其实已经进了会话流。窗口是客户端重试窗口（3s/15s/60s）。
  彻底解决要让 ingress 先查幂等再校验，跨了一次服务边界。
- **`ConvService` 的 TOCTOU**：先读 actor 角色再写，两步不在一个事务里。
- **群主不能直接退群**：必须先 `TransferOwner`。不做隐式自动转让 —— 那会在无人
  知情的情况下把管理权交给某个人。

---

## 12. 术语

| 词 | 含义 |
|---|---|
| conv | 会话 ID。群是 `g:<id>`，单聊是 `p:<uid>:<uid>`（`PairConvID` 生成时小的在前，`ParsePair` 解析时不要求） |
| seq | **会话内**序号。跨会话比较没有意义 |
| cmid | `client_msg_id`，客户端生成的幂等键。重试用同一个 |
| raw | 入口 topic，`key = conv_id`，64 分区 |
| kafka-seq | 出口 topic，分区号与 raw 一一对应，记录头带 seq/ts/raw_off |
| kind | 消息种类。空 = 用户消息；流内另有 `conv_event` / `revoke` / `card_update`；`read` 只在 Push 里、不落库。见 `docs/kinds.md` |
| actor / target | 事件的发起者 / 被操作者。`conv_msg.sender` 存的是 actor |
| 时间包络 | `max(本条 ts, 之前所有条目的 ts)`，单调不降，抵抗 broker 时钟回拨 |
| sid | 会话 ID（gwx 的概念），presence 的 hash field |
| 快照 | sequencer 把内存状态写成 PG 的一笔事务，同时推进检查点 |
| fence | epoch 不匹配导致快照被拒，僵尸实例的退出机制 |
| 帧预算 | 一帧最多能装多少 payload，默认 64KB |

---

## 13. 文档索引

| 文件 | 讲什么 |
|---|---|
| `README.md` | 架构、协议、业务规则、已知限制（最完整的一篇） |
| `docs/handover-2026-12.md` | **最近一轮交接**：review issue 修复、观测体系、压测结论 |
| `docs/seq.md` | 定序设计：不变量、恢复/围栏、运维约束（动 sequencer 前必读） |
| `docs/sequencer-handover.md` | 定序模块的心智模型、易踩点、运维手册 |
| `internal/sequencer/README.md` | 13 条不变量与代码位置对照 |
| `internal/gateway/README.md` | 客户端协议：命令表、错误码表、拉历史、下行推送 |
| `docs/observability.md` | 日志/指标/trace 的配置、指标清单与排查手册 |
| `docs/partitioning.md` | `conv_msg` 分区、冷归档与异步导出 |
| `docs/pushing.md` | 大规模群推送策略（P1 已实施,档 2+ 暂缓） |
| `docs/business.md` | 业务语义接入：撤回、已读、bot/通话记录、调用方鉴权 |
| `docs/kinds.md` | 消息 `kind` 注册表：body 格式、写入方、客户端行为 |
| `docs/sdk.md` | SDK 设计 v2 与已实现范围 |
| `docs/bench.md` | 端到端压测方法与 2026-12 基线 |
| `docs/style.md` | 代码规范：benchmark / 注释 / 错误 / 生成代码 / 测试 / 状态写入 |
| `docs/oa-integration.md` | OA 接入：2a 已实现,2b/2c 待实施 |
| `docs/offline-push.md` | 与推送网关的离线触达契约 |
| `docs/client-completion.md` | 客户端能力 L1–L11 实施记录 |
| `docs/web-wasm.md` | Web/WASM(P5)评估,未实施 |
| `docs/README.md` | 文档总索引与维护约定 |
| `e2e/README.md` | 怎么起一套完整环境、验的清单、端口表 |
| `docs/review-2026-11*.md` | 2026-11 审查快照（问题已处理,不再追代码） |

---

## 14. 变更历史

`git log --oneline`。每个 commit message 都写了「改了什么 + 为什么」，
比这份文档细。几条值得单独知道的：

| commit | 事 |
|---|---|
| `3cc6b07` | `pending` 从 dedupKey 单键改成 `(key, seq)`。1s 窗口下 20% 复现 |
| `fcf2a95` | 状态变更在管理接口返回前同步推进 raw，消除「先发消息后显示入群」 |
| `e84a654` | 历史帧预算截断方向修正。端到端才发现的真 bug |
| `498dc5f` | pusher 内嵌进 core，形态 A 收敛成两个进程。端到端 18 条断言复跑全绿 |
| `6c320a2` | 多网关 + 崩溃套件抓出 pushclient 退避窗口缺陷：传输失败即弃连接，下一条全新拨号 |
| `70c2be3` | rebalance 套件：扩缩容、kill -9 分区交接、交接窗口零丢失，18 条断言全绿 |
| 早期（2026-11） | 形态 B 落地：新增 cmd/ingress、cmd/sequencer；cmd/store 退成纯消费者（9093 的 HistoryService 没有调用方，历史由 cmd/ingress 提供）。当时形态 B 端到端 18 条断言全绿（标准套件现在是 52 条） |
