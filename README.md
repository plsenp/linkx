# linkx

IM / 游戏向的长连接消息接入链路:长连接网关 → 消息服务 → Kafka → 定序 → 存储/推送。

```
客户端
  │  WS / 裸 TCP
  ▼
gateway ──gRPC──> core(形态 A)
   │                
                    ├─ ingress   校验(前置) + 写 raw(64 分区, key = conv_id)
                    │     └─ 读 conv 状态:会话 / 成员 / 封禁
                    ├─ conv      ConvService(状态写入)+ relay(outbox → raw)
                    ├─ sequencer 去重 + 会话内 seq
                    ├─ store     消费 kafka-seq,落进 conv_msg
                    ├─ history   HistoryService:读 conv_msg,先校验成员
                    └─ pusher    下行推送(kafka-seq 的读者,Redis 路由)
                          │
                    raw ──┴──> kafka-seq

gateway ──> Redis(online:<uid>):谁在线、在哪几个网关 → pusher 据此路由
```

## 两种部署形态

以「可独立部署」为基准划分:

| | 形态 A(小规模) | 形态 B(大规模) |
|---|---|---|
| gateway | 独立进程 | 独立进程 |
| ingress / conv / sequencer / history / store / pusher | 一个 `core` 进程 | 各自独立 |
| store 消费者 | core 里(`store.enabled`) | `cmd/store` |
| pusher | core 里(`pusher.enabled`) | `cmd/pusher` |
| 网关怎么找下游 | `core_addr`(指向 core) | `core_addr`(指向 ingress 服务) |

gateway 的 `Sender` 接口在两种形态下完全一致,只换地址。入口服务
(Ingress/Conv/History/Read/Admin)的装配**只有一份**,在 `internal/wire`;
进程骨架(日志/PG/NATS/信号/子系统记账/优雅关停)在 `internal/app`。
`cmd/core` 与 `cmd/ingress` 只保留「形态 A / 形态 B」特有的部分
(是否内嵌 sequencer/store/pusher,以及关停顺序)。

**打包不减中间件**:形态 A 仍然需要 Kafka + PG + NATS + Redis。少的是进程数,
不是依赖;模块之间仍然走 Kafka 与 NATS,不做内存直连——否则 A 和 B 的行为会分叉。

## 目录与可见性

**对外可见(可以被其他 module import)**:`proto/`(跨语言协议)与 `sdk/`(Go 服务端 SDK、Rust/Dart 客户端与绑定)。
其余全部收在 `internal/` 下 —— OA、客户端等外部使用方只依赖 `proto/`(以及 `sdk/`),
不会(也不能)依赖服务实现。这个边界由 Go 的 `internal/` 规则在编译期强制。

| 目录 | 内容 | 状态 |
|---|---|---|
| `sdk/` | SDK:`spec/` 语言无关基准、`rust/` 客户端内核 + native I/O/C ABI、`dart/` 绑定、`flutter/` Android 真机 IM demo、`go/` 服务端接入 | 已实现;Android 真机已联调,iOS/macOS 与 AAR/XCFramework 待补 |
| `proto/` | **服务端线上协议**的唯一来源(protobuf + buf),公共契约;SDK 控制协议在 `sdk/proto` | 可用 |
| `internal/app/` | 进程骨架:日志、PG/NATS 连接、信号、子系统记账、gRPC 优雅关停 | 可用 |
| `internal/wire/` | 装配层:core / ingress 共用的配置形状(`EntrySettings`)与入口服务装配(`NewEntry`) | 可用 |
| `internal/obs/` | 可观测性:日志(slog + trace_id)、指标(Prometheus)、链路追踪(OTel/OTLP) | 可用 |
| `internal/authcontract/` | token 认证的中立契约(`Authenticator` / `ErrAuthFailed`),切断 client 对 gateway 的反向依赖 | 可用 |
| `internal/gateway/` | 长连接接入:认证、协议、ack、心跳、下行扇出(`GatewayPushService`) | 可用 |
| `internal/presence/` | 在线状态:uid → 网关列表(Redis hash,field 级 TTL) | 可用 |
| `internal/ingress/` | `IngressService`:校验 → 写 raw → 等 seq | 可用 |
| `internal/conv/` | 会话状态:读写 + `ConvService` + outbox relay | 可用 |
| `internal/sequencer/` | 每个 raw 分区一个 worker:去重 + seq 分配 | 可用 |
| `internal/store/` | 消费 kafka-seq,落进 `conv_msg`;`Load*` 供 `history` 读 | 可用 |
| `internal/history/` | `HistoryService`:分页 + 成员校验 | 可用 |
| `internal/read/` | `ReadService`:已读位置(只前进的指针)与会话列表 | 可用 |
| `internal/profile/` | `ProfileService`:用户资料只读投影(业务方同步写、网关批量读) | 可用 |
| `internal/pusher/` | 消费 kafka-seq:收件人 → 在线 → 按网关分组 → 推送(批内按 conv 并行) | 可用 |
| `internal/seqmsg/` | kafka-seq 记录的解析(store 与 pusher 共用) | 可用 |
| `internal/kafkawire/` | raw / kafka-seq 记录头契约(零依赖,生产与消费两侧共用) | 可用 |
| `internal/deliver/` | 投递请求/结果的数据结构(切断反向依赖) | 可用 |
| `internal/media/` | 媒体上传/下载 HTTP 服务(独立进程,`cmd/media`) | 可用 |
| `internal/admin/` | 管理查询 AdminService(只读,独立端口,让后台不直连 PG) | 可用 |
| `internal/archive/` | 冷数据归档/导出/GC(对象存储) | 可用 |
| `internal/bizevent/` | 业务事件消费框架(参考实现,供后续业务接入) | 可用 |
| `internal/clients/ingressclient/` | 把 `IngressService` 包成 `gateway.Sender` | 可用 |
| `internal/clients/historyclient/` | 把 `HistoryService` 包成 `gateway.History` | 可用 |
| `internal/clients/pushclient/` | 把 `GatewayPushService` 包成 `pusher.Client`(按地址池化连接) | 可用 |
| `internal/clients/authclient/` | 把认证服务的 Verify 包成 `gateway.Authenticator`(缓存/单飞/限流) | 可用 |
| `internal/clients/convclient/` | 把 `ConvService` 包成 `gateway.Convs` | 可用 |
| `internal/clients/readclient/` | 把 `ReadService` 包成 `gateway.Reads` | 可用 |
| `internal/clients/profileclient/` | 把 `ProfileService` 包成 `gateway.Profiles` | 可用 |
| `internal/caller/` | 服务间调用身份(令牌 + 调用方白名单) | 可用 |
| `internal/config/` | 配置加载(`Duration`、日志级别) | 可用 |
| `migrations/` | PG 表结构(定序/会话/outbox/消息/冷数据/已读/资料/去重)与分区 seed | 可用 |
| `cmd/gateway/` | 接入进程 | 可用 |
| `cmd/authmock/` | 认证服务的参考实现(仅 e2e 与本地联调) | 可用 |
| `cmd/core/` | 形态 A:ingress + conv + sequencer + history + read + profile + store + pusher | 可用 |
| `cmd/ingress/` | 形态 B:入口面(IngressService + ConvService + HistoryService + ReadService + ProfileService)+ relay | 可用 |
| `cmd/sequencer/` | 形态 B:定序(raw → kafka-seq) | 可用 |
| `cmd/store/` | 形态 B:落库消费者(纯消费,无端口) | 可用 |
| `cmd/pusher/` | 形态 B:下行推送 | 可用 |
| `cmd/archiver/` | 冷数据归档 / 导出任务 / 对象 GC | 可用 |
| `cmd/media/` | 媒体服务进程 | 可用 |
| `e2e/` | 端到端验证:compose + 断言用例(每日定时 + 手动触发,不在每个 PR 的必跑路径) | 可用 |
| `docs/` | 跨模块设计文档(定序、OA 接入等) | 可用 |

## 依赖

- Kafka:raw 与 kafka-seq 各 64 分区,分区数必须一致。raw 需要
  `message.timestamp.type=LogAppendTime`、`cleanup.policy=delete`、保留 ≥72h。
- PostgreSQL:`migrations/` 里的全部表,**按文件名升序执行**(sequencer 检查点/去重/事件持久去重、会话/成员/outbox、消息、冷表、已读)+ 64 行分区 seed。建表步骤见「跑起来」。
- NATS:sequencer 用它把 seq 回给 ingress;pusher 还用它订阅已读回执事件。
  **回 seq 只是加速通道**,丢了不影响正确性(客户端会重试并命中去重);
  pusher 需要 `nats_url`,未配置时拒绝启动。
- Redis(≥ 7.4):在线状态,客户端用 [rueidis](https://github.com/redis/rueidis)。
  **写端**(gateway)需要 hash field 级 TTL(`HEXPIRE`),7.4 才有,启动时用
  探针验证,不支持直接拒绝启动——降级成「推送永远找不到人」比不启动更难查。
  不配 `redis.addr` 则不启用,网关仍然收发。
  **读端**(core 内嵌的 pusher,或形态 B 的 `cmd/pusher`)只用 `HVALS`,
  没有版本要求;但 `redis.addr` 必填 —— 不知道谁在线就不知道该推给谁。

## 跑起来

```bash
# 1. 建表。用迁移 runner:**按文件名升序执行,已应用的版本记在
# schema_migrations 里,重复执行自动跳过**。不要手写 for 循环 —— 0007
# 的分区子表不可重跑(重跑报 relation already exists),而 0007 之后的
# 文件漏掉不会在启动时报错,只在运行时表现为「插入失败」或「功能不可用」。
./scripts/migrate.sh "$PG_DSN"
```

### 形态 A:两个进程

```bash
# core:先起,把 gRPC 端口准备好。store 与 pusher 默认内嵌
cd cmd/core
cp config.example.json core.json          # 改 pg_dsn / kafka / nats / instance_id / redis
go run . -config core.json

# gateway
cd cmd/gateway
cp config.example.json gateway.json       # 改 core_addr / tokens / gateway_addr / redis
# 生产必须配 tls（cert_file + key_file）；不配就是明文，启动会打 WARN。
go run . -config gateway.json
```

### 形态 B:五个进程

把 core 换成四个独立消费者进程(`store.enabled` 与 `pusher.enabled` 置 false,
或干脆不起 core)。**gateway 的 `core_addr` 指向 ingress 进程** —— 它是网关
唯一要连的下游地址,Send / 历史 / 会话管理 / 已读 / 用户资料等服务都在上面。

```bash
# ingress:校验 + 会话状态 + 历史(对网关的整个入口面)
cd cmd/ingress
cp config.example.json ingress.json       # 改 pg_dsn / kafka / nats
go run . -config ingress.json

# sequencer:定序。多实例时 instance_id 必须各不相同
cd cmd/sequencer
cp config.example.json sequencer.json
go run . -config sequencer.json

# store:落库消费者(无端口,纯消费)
cd cmd/store
cp config.example.json store.json
go run . -config store.json

# pusher:推送消费者
cd cmd/pusher
cp config.example.json pusher.json        # 改 kafka / pg / redis / nats_url
go run . -config pusher.json

# gateway:core_addr 指向 ingress 的 gRPC 端口
cd cmd/gateway
cp config.example.json gateway.json
go run . -config gateway.json
```

形态 B 的扩容就是多起实例:sequencer 靠不同的 `instance_id` 保住分区归属;
store 与 pusher 是普通消费组,rebalance 自动分摊。从形态 A 迁到 B 时,独立
store / pusher 沿用与 core 内相同的消费组(`linkx-store` / `linkx-pusher`),
已提交的 offset 与检查点天然连续,切换期间的消息不会漏。

**`pusher.enabled` 默认开启,且 `redis.addr` 缺失时 core 拒绝启动。**
这是有意的:推送失效的表象是「用户收不到消息」,等用户报障发现,比启动失败
晚得多。确定不推送的部署显式置 false。

gateway 起两个端口:`listen`(长连接,对客户端)与 `grpc_listen`(下行推送,
对集群内的 pusher)。`gateway_addr` 要填成 pusher 能拨到的 `host:port`,端口
与 `grpc_listen` 一致——它被写进 Redis,pusher 拿到什么就拨什么。

`instance_id` 必须每个 core 实例不同:它是 kafkarun 的静态成员 ID,用于重启后
保住分区归属、避免 rebalance。

`tokens` 是开发用的静态 token 表(token → uid)。生产要换成签名校验,但
`gateway.Authenticator` 接口不变。

## 协议

分两层:

- **客户端 ↔ gateway**:外层帧由 gwx 的 LengthField codec 定义
  (4B 总长 + 1B ver + 1B cmd + 4B seq + 1B extLen + ext + payload),
  payload 是 protobuf。见 [`proto/linkx/gateway/v1/gateway.proto`](proto/linkx/gateway/v1/gateway.proto)。
  命令、错误码、协议版本见 [`internal/gateway/README.md`](internal/gateway/README.md)。
- **gateway ↔ ingress**:gRPC,见
  [`proto/linkx/ingress/v1/ingress.proto`](proto/linkx/ingress/v1/ingress.proto)。
  业务拒绝走 `SendResponse.error`(正常返回),传输故障走 gRPC status ——
  两者的重试语义不同,不能混。
- **pusher ↔ gateway**:gRPC 反向,见
  [`proto/linkx/gateway/v1/push.proto`](proto/linkx/gateway/v1/push.proto)。
  下行没有业务拒绝这一档:推不动就是推不动,不回错误码。
- **gateway ↔ history**:gRPC,见
  [`proto/linkx/history/v1/history.proto`](proto/linkx/history/v1/history.proto)。
  客户端拉历史走 `CMD_HISTORY` 帧,网关转给这个服务;`uid` 由网关从连接上取。

`IngressService.Send` 是「校验 → 写 raw → 等 seq」的完整用例。校验是它的第一步,
不是独立服务:规则变化靠滚动发布,校验必须早于任何写操作(一旦分配 seq 再拒绝,
会话流里会留下空洞)。

## 业务规则

「这个 uid 现在能不能往这个 conv 发消息」由 `ingress.Rules` 判定,按顺序:

| | 规则 | 状态来源 | 拒绝码 |
|---|---|---|---|
| 1 | 未被全局封禁 | `user_ban` | `BLOCKED` |
| 2 | 单聊:必须是双方之一 | 无(由 `conv_id` 推导) | `NOT_IN_GROUP` |
| 3 | 群存在且未解散 | `conv.state` | `CONV_NOT_FOUND` |
| 4 | 在群 | `conv_member.state = 1` | `NOT_IN_GROUP` |
| 5 | 未被禁言 | `conv_member.muted_until` | `MUTED` |

封禁排最前是因为它是全局的,与具体会话无关;单聊排第二是因为它不查库,
可以在最高频的路径上省掉一次往返。

状态的读写都在 [`conv`](internal/conv/):它是**唯一写入方**。别处直接 UPDATE 会让
「校验读到的状态」和「变更提交的状态」不是同一份数据。

三条设计决定:

- **退群 / 被踢不删行**,只改 `state`(2=退群 3=被踢)。保留审计,也让
  「从没进过这个群」和「进过但已经不在」可以分开拒绝。
- **禁言是截止时间戳**,不是布尔值。到期自动解除,不需要解禁消息,也不需要
  清理任务——`user_ban` 同理。
- **单聊不落库**。任何两人之间都可以发消息,会话是隐式的,合法性来自
  「你是双方之一」;伪造别人的 `conv_id` 只会让自己被拒。群 id 不要用 `p:`
  前缀,否则会被当单聊解析。

### 为什么校验不能在 sequencer 之后

sequencer 的核心不变量是「输出只依赖 raw 记录」。如果它在分配 seq 前查群成员,
崩溃重放时成员关系可能已经变了,同一条 raw 会被判成不同结果,seq 会断。

所以判定必须发生在**写 raw 之前**。代价是校验读的状态必须同步可读,这就是
`conv` 存在的原因,也是「状态同步、通知异步」这条规则的由来:

```
退群请求
  └─ 一个本地事务:改 conv_member + 写 outbox
  └─ 提交后立刻把事件推进 raw(占一个 seq,出现在时间线)
  └─ 失败则留给 relay 的定时扫描兜底
```

校验读事务提交后的状态,read-your-writes 成立;时间线上的「X 退群」是投影,
但它在接口返回前就已经拿到了 seq,不会排到后面那条用户消息之后。

### 写入路径

`ConvService` 是状态的唯一写入口。它不直接写 raw,而是走事务性 outbox:

```
ConvService.AddMember
  └─ 一个 PG 事务:{ 改 conv_member  +  INSERT conv_outbox }   ← 同时提交
  └─ 同步推:该会话所有未投递的 outbox → 写 raw → 等 seq → 标记 sent
  └─ 推不动就留给 relay(每 1s)的定时扫描
```

三条性质由这个结构保证:

| 事故 | 为什么不会发生 |
|---|---|
| 状态变了但通知丢了 | 事件在同一个事务里,提交成功就一定有记录;**relay 有界重试**(默认 10 次),超限写 `dead_ts` 进死信,`outbox_dead_total` 必须告警并人工补投 |
| 通知发了但状态没变 | 状态先写,事务没提交就没有记录 |
| 重投产生两条消息 | `cmid = evt-<outbox id>`,sequencer 按 cmid 去重 |

**`kind` header 一路透传**。`deliver.Outbound.Kind` → raw header →
`OutboxRow.Kind` → kafka-seq header。下游靠它区分用户消息与事件/撤回/卡片
更新。`conv_event` 只能由 relay 写;`revoke` / `card_update` 由 ingress 的
专用 RPC 在服务端构造。gateway 的 `SendRequest` 没有 kind 字段,客户端无法
伪造事件往消息流里注入「X 退群了」。完整列表见
[`docs/kinds.md`](docs/kinds.md)。

**事件占 seq**,和用户消息在同一条时间线上。所以一次退群会让会话的 seq 前进
一格。这是有意的:客户端按 seq 排序渲染时间线,事件必须在这个序列里。

**同步投递,但不阻塞在它上面**。状态提交后立刻把事件推进 raw,
所以「加人」返回时「X 加入群聊」已经拿到了 seq,不会被之后那条用户消息
插到前面。三个约束:

- 推的是**该会话所有未投递**的记录,不只是刚写的那一条。上一次投递失败
  留在 outbox 里的旧事件必须先出去,否则顺序还是反的。
- 投递失败**不影响操作结果**。状态已经提交、回滚不了,失败的记录留给 relay。
  调用方看到成功只意味着状态变了,不意味着事件已经进了 raw。
- 有独立的时限(`event_sync_timeout`,默认 2s)。它不跟 RPC 一样长:
  一个卡住的 Kafka 不该把管理接口一起挂住。

代价是 Kafka 抖动时加人/退群最多慢这个时限。管理操作低频,值得。

### 角色

| 角色 | 怎么获得 | 能做什么 |
|---|---|---|
| 群主 owner | 建群,或由现任群主 `TransferOwner` | 解散、转让、设/撤管理员、踢人、禁言 |
| 管理员 admin | 群主 `SetRole` | 加人、踢人、禁言(只能对普通成员) |
| 成员 member | `AddMember` | 发消息、退群 |

两条硬规则:

- **`SetRole` 设不了群主。** 转让要同时降一个人、升一个人,必须是原子的,
  所以单独一个 `TransferOwner`。用 `SetRole` 设 `OWNER` 返回 `InvalidArgument`。
- **同级不能互相操作。** 管理员踢不动管理员,也没人能踢群主。判定是
  `roleRank` 的严格大于,不是「至少管理员就行」—— 否则一个管理员可以把
  另一个降级,群里的权力结构变成先下手为强。

`conv_member` 上有部分唯一索引 `(conv_id) WHERE role = 2 AND state = 1`,
保证每个群最多一个在群群主。这条不变量之前只靠代码守,而 `TransferOwner`
是「先降后升」两步:顺序写反就短暂出现两个群主,中间失败则一个都没有。
交给数据库守之后,顺序错了直接违反约束(它是非 deferred 的,语句边界就检查)。

原群主转让后降为**普通成员**,不是管理员。多留一个管理员不是转让的语义,
新群主需要的话可以自己 `SetRole`。

### 已知限制

- **重试与状态变更的竞态**。消息已拿到 seq 但 ack 丢了,之后用户退群,他重发
  同一条会被拒绝——而那条消息其实已经进了会话流。窗口是客户端重试窗口
  (3s / 15s / 60s)。彻底解决要让 ingress 先查幂等再校验,那需要读 sequencer
  的状态,跨了一次服务边界。当前接受这个窗口。
- **没有缓存**。每条消息查 1~2 次 PG。单实例 1 万 QPS 就是 1~2 万 QPS 的简单
  查询,单机 PG 能扛。加缓存必须同时解决跨实例失效:状态由某个实例写入,
  校验分散在所有实例,否则「退群后还能发消息」的窗口就等于 TTL。
- **权限判定的 TOCTOU 窗口**。`ConvService` 先读 actor 的角色再写,两步不在
  一个事务里。检查完到写入之间角色被降级,操作仍然会成功。管理操作低频,
  角色变更接口也少,不值得为此加行锁。
- **群主不能直接退群**。退群会让群失去所有者。现在要先 `TransferOwner` 把群主
  转给别人,再退;没有「群主退群即自动转让」的隐式行为——那会在无人知情的情况下
  把管理权交给某个人。
- **`conv_msg` 已分区 + 冷归档,但只按 conv HASH 分区**。64 个分区按
  conv_id 打散(0007),90 天热窗口外的行由 archive 服务搬到对象存储
  (0008 + `internal/archive`)。按时间分区没有做:查询模式都是「某会话的
  一段 seq」,时间分区帮不上,反而让跨分区查询变多。
- **拉历史没有本地缓存**。每次打开会话打一次 PG。`(conv_id, seq)` 是主键,
  走的是索引扫描,但热点会话翻页会把同一段数据反复读出来。
- **`ConvService` 等服务间身份用令牌,不是 mTLS**。`internal/caller` 做
  令牌 + 调用方白名单(默认拒绝、常量时间比较),身份在 ctx 里按调用方名字
  授权。mTLS 的分期方案见下文「网关不支持 mTLS」一节。
- **群成员列表缓存默认开启,失效靠会话事件驱动**。缓存条目按 conv 只存在
  于一个 pusher 进程内 —— 一致性前提是「同一会话的记录落在同一 Kafka 分区、
  由同一实例按序处理」,所以成员变更事件到达的那一刻就是缓存失效的分界线,
  不需要跨实例广播。TTL(默认 30s)只是事件链路长时间断开时的兜底;
  分区 rebalance 时 pusher 会清空整个缓存(避免分区迁回后旧成员表在 TTL
  窗口内继续使用)。可以用配置关闭缓存排查问题。
- **pusher 只在批内按 conv 并行,同会话仍然串行**。一批记录按 conv 分组,
  组间并行(`BatchConcurrency`,默认 8)、组内串行,offset 仍是整批 barrier
  之后单点提交。这样一条大群消息的扇出只堵它自己的 conv,不再堵整个分区;
  但同一会话的连续消息必须按序处理,单会话(尤其大群)的扇出成本仍是串行的,
  压测尚未覆盖 1k/10k 成员场景。并行实测见 `docs/bench.md`(push p50
  730ms → 203ms)。
- **推送可能早于落库**。store 与 pusher 是并行读同一个 kafka-seq 的两个消费者,
  所以客户端收到推送时,那条消息不一定已经出现在 `conv_msg` 里。这不是 bug,
  是这条链路的固有性质:补缺口(FORWARD)不能「拉一次就断定没漏」,要再确认
  一次;`e2e/` 里的 `historyUntil` 就是这个模式。
- **网关不支持 mTLS,证书也不热更新**。长连接面向公网 App,客户端证书没有可
  分发的方式;服务间身份走 `internal/caller` 的令牌,不走证书。证书轮换靠
  滚动重启——见 `internal/gateway/README.md` 的「TLS」一节。
  **生产强制**:`profile=prod` 时网关缺 TLS 配置直接拒绝启动;media 没有内置
  TLS,prod 时必须显式 `behind_tls_proxy=true`(由前置 TLS 代理终止 TLS)。
  服务间 mTLS 的分期方案:① 先补齐网关↔core/ingress 的 TLS 与证书轮换;
  ② 再引入 mTLS(证书分发走部署编排,滚动重启轮换);③ 最后把 caller 令牌
  退化为可选的身份补充。当前令牌仍是服务间唯一身份来源。



## 消息历史

store 消费 kafka-seq,把每条记录按 `(conv_id, seq)` 落进 `conv_msg`。

| 字段 | 含义 |
|---|---|
| `conv_id`, `seq` | 主键。seq 是**会话内**序号,跨会话比较没有意义 |
| `sender` | 用户消息是发送者;事件消息是**发起者**(actor),不是被操作的人 |
| `kind` | 空 = 用户消息;流内另有 `conv_event` / `revoke` / `card_update`;仅 Push 的 `read` 不落库。见 [`docs/kinds.md`](docs/kinds.md) |
| `ts` | sequencer 的时间包络,单调不降。展示顺序用它,不用 raw 的写入时间 |
| `stored_ts` | 落库时间。与 `ts` 的差值是消费延迟 |

**主键就是幂等键。** 重复消费(offset 提交失败、rebalance)会撞主键,
`ON CONFLICT DO NOTHING` 直接跳过,不需要额外的去重表。写入返回的行数与
输入条数的差值就是重复量,记在 `Stats().Duplicates`。

**offset 在写入成功之后才提交。** 反过来做,失败的那批会永久丢失——
Kafka 的 offset 一旦提交就回不去。代价是提交失败时重新消费,靠主键吃掉。

**重试针对内存里的同一批,不是重新 poll。** franz-go 的消费位置在 poll
返回时就已推进,「不提交 + 重新 poll」不会重拉旧批,而后续批次写成功后的
提交(offset+1)会越过失败批的恢复点——那才是真的永久丢失。store 因此没有
放弃预算:PG 持续故障会把分区堵住(本实例停止 poll,但组管理/心跳在独立
goroutine,不会被踢出组;进程重启后从检查点重读),数据不会缺,代价是停摆
期间实例不推进、需要告警。pusher 同理在内存里重试,只是它有 `retry_budget`,
超预算才放弃并提交。

**永久错误是例外:会跳过并提交。** 约束/数据异常这类重试不会变好的错误逐条
跳过,计入 `Stats().Dead` 与 `linkx_store_insert_permanent_errors_total`;
这部分数据会永久缺失,必须告警并人工补,不要把它当成「PG 抖动会自愈」。

**畸形记录跳过但提交。** 缺 seq、缺 sender 的记录无法落库(主键缺值),
留着它会永远卡在这个分区。计数在 `Stats().Invalid`。

### 拉历史

客户端发 `CMD_HISTORY`,网关转给 `HistoryService`,结果用 `CMD_HISTORY_RESULT`
回来(帧头 Seq 与请求一致)。走长连接而不是单独的 HTTP 入口:打开会话之前
必然已经有一条认证过的连接。

```
BACKWARD(默认)  seq=0 从最新开始   往上翻
FORWARD         seq=0 从最旧开始   补齐断线缺口
```

`msgs` 一律升序,与方向无关。响应会被截两次:`limit` 管条数(默认 50,上限
200),网关再按帧预算截一次字节(默认 64KB 一帧)。客户端看到 `has_more`
就继续翻,不要假设「要多少给多少」。

**权限在服务端判,不在网关判。** 网关只把连接上的 uid 填进请求;
`history.Service` 查「是不是成员」——单聊看 conv_id 里的双方,群聊要求
**当前在群**(退群等于放弃这个会话,包括历史)。会话不存在、不是成员、已退群
一律返回 `FORBIDDEN`:分开报错等于确认了「这个群存在」。

**消费组必须与 sequencer 不同。** 共用一个组会让两个消费者互相抢分区:
store 拿到一半、sequencer 拿到另一半,两边都缺数据。

### 事件与消息的顺序

事件和用户消息走同一条 raw,seq 的顺序就是时间线顺序。管理接口在返回前
已经把事件推进了 raw,所以「加人之后立刻发消息」不会反:

```
seq 1  8001 加入群聊        ← AddMember 返回前就已经拿到 seq
seq 2  8002 发消息
seq 3  8002 退群
seq 4  8001 发消息
```

早期版本这里是反的(seq 1 是消息、seq 2 才是「加入群聊」),因为事件完全靠
relay 的定时扫描。修法是让 `ConvService` 在每个状态变更返回前调
`relay.DeliverPending`,见上面的「写入路径」。

**残留的窗口**:同步投递失败(或进程正好在这一步崩掉)时,那条事件仍然由
relay 补投,顺序就会退化成旧的形态。客户端应以状态为准,事件只是提示 ——
这条约束不会因为同步投递而消失,只是从常态变成了异常路径。

## 在线状态

推送要知道「这个用户现在连在哪几个网关」。这份映射由一个 Redis hash 维护,
gateway 在连接认证成功时写、在连接关闭时删。

```
online:<uid>                       hash
  <sid>  →  <gateway 地址>         一条连接一个 field,各自有 TTL
```

**field 是会话 ID,不是设备号。** 同一用户多端多连接时每个 field 精确对应一条
连接;注销只删自己那条,不会误删同一设备上重连出来的新会话。也避免「读-改-写
整个 hash」——那在有并发注销时会互相覆盖。

**value 只有网关地址,没有设备信息。** 设备过滤在推送请求里带,由网关用
gwx 的 `Registry.Sessions(uid, device)` 在本地做。少存一个字段就少一处格式约定。

### 钩子

| 时机 | 动作 |
|---|---|
| `OnAuthed` | `Register(uid, sid)` |
| `OnClose` | `Unregister(uid, sid)` |

不用 `OnDeauthed` 注销:它只表示身份被撤销,连接可能还在、还会收帧。只有
`OnClose` 才是「这条连接不存在了」。

### TTL 是崩溃兜底,不是刷新机制

正常关闭走 `HDEL`,TTL 只在网关被 `kill -9`、来不及注销时生效。所以 TTL 可以
设得长(默认 90s),续期开销也就低(30s 一次,TTL/3,留两次失败余量)。

续期一次 `HEXPIRE` 同时做两件事:把 TTL 推后,并修掉「有 field 但没有 TTL」的
条目——`HEXPIRE` 会给传入的每个 field 设 TTL,不管它原来有没有。返回值里
`-2` 表示 field 或 key 根本不存在(Redis 重启、被驱逐、进程死在 HSET 之前),
这时要连值一起补写。

### 失败的处理

| 情况 | 处置 | 理由 |
|---|---|---|
| 认证时 Redis 抖动 | 放行,打 Warn,条目留在本地账本等续期补写 | 在线状态是推送路由,不是访问控制。为它拒绝认证比丢推送严重得多 |
| 注销时 Redis 抖动 | 打 Warn,等 TTL | 本地账本必须立刻删,否则续期会把一条已关的连接续成「活着」 |
| Redis < 7.4(无 `HEXPIRE`) | **启动失败** | 能力缺失,重试不会变好。静默降级会留下一个「看起来在跑、推送永远找不到人」的网关 |
| 启动时 `NewClient` 失败 | **默认降级**:只 Warn,本实例不参与在线状态,**需重启恢复**;`redis.require_on_start=true` 时改为启动失败 | 没有可用的 client,运行期无法自动重连。拒绝启动会让 Redis 的一次重启拖垮所有网关;要求 fail-closed 的部署显式打开 |
| 启动探针 `Check` 非版本错误 | Warn,后续操作会自动重试 | client 已建立,运行期断线由 rueidis 重连 |

注意 `NewClient` 失败与 `Check` 失败不是一回事:前者没有 client,只能重启;
后者已经拿到 client,Redis 恢复后会自动接管。`presence.Check` 遇到 `HEXPIRE`
不支持时仍然 fail-closed。

### 已知窗口

- **网关崩溃后,TTL 内推送还会打到它。** 那段时间的推送会失败,消息仍在
  `conv_msg` 里,客户端重连后按 seq 拉取。TTL 越短窗口越小,续期越频繁;
  默认 90s 是「崩一次晚一分半才干净」与「每 30s 一次续期」的折中。
- **`gateway_addr` 是对 pusher 可达的 gRPC 地址。** 端口与 `grpc_listen` 一致,
  主机部分必须是别的进程能连上的地址——填 `127.0.0.1` 会让推送打回自己,
  填 `0.0.0.0` 会拨到一个不存在的目标。启用 Redis 却没填时,gateway 拒绝启动;
  填了不带端口的值也在启动时拒绝(否则失败信息只出现在 pusher 那边)。

## 下行推送

```
kafka-seq ──> pusher ──> Redis(online:<uid> 查网关) ──> 按网关分组
                │                                        │
                └────── 一条消息 × 一批 uid ────> GatewayPushService.Push
                                                         │
                                    Registry.Sessions(uid, device) → 本地扇出
```

`pusher` 消费 kafka-seq(分区键 conv_id),算出「这条消息该推给谁」;
`gateway` 只负责「把这条消息写到本机的连接上」。两者的边界就是那条 RPC。

### pusher 怎么算收件人

| 会话类型 | 来源 | 代价 |
|---|---|---|
| 单聊 `p:a:b` | 直接从 conv_id 解析 | 零查询 |
| 群聊 | `conv_member WHERE conv_id=? AND state=1` | 一次索引扫描 |

单聊不落 conv 表(见 `migrations/0003_conv.sql` 的注释),所以判定类型不需要
查库 —— 伪造别人的单聊 conv_id 只会让发送者自己被校验拒掉。

**会话事件要多加两个人。** 退群/被踢之后,那条事件才通过 outbox → raw →
sequencer 走到这里,而成员状态在事务里早就改了。只按成员表算的话,当事人
永远收不到「你已被移出群聊」,客户端会一直显示那个群。所以 `kind=conv_event`
的消息会把 `actor_uid` 和 `target_uid` 补进收件人。

**推送不排除发送者。** 他的其他端需要这条消息;当前端会收到一份重复,按
`(conv, seq)` 去重。为「发送者本人」单开一条规则只会让「谁能收到」有两个答案。

### 重试与放弃

| 失败点 | 处置 |
|---|---|
| 查成员 / 查在线失败 | 不提交 offset,在内存里退避重试同一批(100ms 起翻倍,封顶 5s) |
| 超过 `retry_budget`(默认 2m) | 放弃这批并提交,计入 `dead` |
| 某个网关推送失败 | 只计数,继续。其他网关已经收到了,重试整条等于重复推送 |

放弃的这批消息仍在 `conv_msg` 里(store 是独立消费者),客户端重连能拉到。
不放弃的话,一个卡住的分区会一直拖住后面所有消息——franz-go 没有
`max.poll.interval`,不会被踢出消费组,所以没有「系统帮你恢复」的兜底,
只能靠自己的预算止损。pusher 还有一道 `push_budget`(默认 30s):单个网关
黑洞时 `pushAll` 对每条消息同步等 `push_timeout`,一批几百条就能让实例数分钟
不 poll;超预算后放弃本批剩余推送并提交,计数在 `push_budget_exhausted`。

`pusher` 用 `ConsumeResetOffset(AtEnd)` 而不是 store 的 `AtStart`:store 消费的
是**数据**(历史必须补齐),pusher 消费的是**动作**(把历史重推一遍等于给每个
在线用户发一堆重复帧)。

### 为什么按 uid 寻址,不按 sid 直投

`online:<uid>` 的 field 是 sid、值是网关地址,看起来可以直接按 sid 投。不行:
那是注册那一刻的快照。连接断开后 TTL 还要兜底一段时间(默认 90s),这期间
按 sid 直投会打到已经不存在的会话上。按 uid 查 `Registry` 拿到的是实时视图。

代价是每个 uid 一次分片锁下的 map 查找,而不是一次哈希猜中——但猜错的那次
会写进一个死连接。

### 为什么 RPC 是批量的

一条群消息的收件人是几百上千。一次 RPC 只推一个 uid,单条消息就是几百次
RPC,而每次 RPC 的大部分字节都是同一条消息体。所以形状是「一条消息 ×
一批 uid」:

- 消息体只序列化一次,同一批收件人共享;
- pusher 按网关分组,每个网关只发一次;
- 响应只给三个计数,不给逐 uid 结果——大群里逐 uid 的响应比消息本身还大,
  而 pusher 拿到结果也做不了什么(重试由 `(conv, seq)` 幂等性兜底)。

### gateway 侧怎么扇出

`Registry.Sessions(uid, device)` 拿到本地连接,全部收齐后调**一次**
`gwx.Broadcast`:它按 codec 分组,整组只编码一次、共享同一份字节。逐 uid
各调一次会把同一份 payload 编码 N 遍,群消息的 N 是几百上千。

`Device` 为空推给所有端。过滤在网关做而不是 pusher 做:presence 里只有 sid
(不带设备),设备名就在 `Registry` 的会话上,本地过滤是一次 map 查找。

### 失败语义

| 情况 | 表现 | 处置 |
|---|---|---|
| 单条连接写失败(慢消费者/正在关闭) | 计入 `failed`,RPC 仍成功 | 不重试。连接大概率马上断,客户端重连后拉历史 |
| presence 说在线、本机没有 | 计入 `offline` | **观测信号**,不是控制流。持续偏高说明 TTL 太长,或有网关刚崩过 |
| payload 超 codec 上限 | `InvalidArgument` | 上游 bug。预检掉,而不是让 Broadcast 对每条连接各失败一次 |
| 网关整体不可达 | gRPC error | 退避重试。重复推送安全,客户端按 `(conv, seq)` 去重 |

推送是尽力而为:可靠投递由 `(conv, seq)` 的持久化 + 客户端重连拉历史保证,
不靠这条通路。所以没有任何「推送失败 → 重试 → 还是失败」的升级路径。

### 顺序

pusher 在一批记录内**按 conv 分组、组间并行、组内串行**(`BatchConcurrency`,
默认 8),offset 仍是整批 barrier 之后单点提交。同一会话的消息仍由「分区 +
组内串行」保证顺序,不同会话可以并行;单群扇出只堵它自己的组。

`Push` 内部串行处理 uids,但**不保证与另一次 `Push` 之间的顺序**。同一会话
的消息必须由 pusher 串行推送——因为分区键是 conv_id,同一会话天然落在同一个
分区、同一个消费者的同一条串行流里,只要不并发调用就成立。

### 关停顺序

先 `GracefulStop` 推送端口,再排空长连接。反过来的话连接正在逐个消失而推送
还在进来,每次 `Push` 都把这些 uid 记成 `offline`——关停期间的监控会凭空多出
一批「presence 脏了」。

## 代码生成

```bash
make gen     # proto + sqlc 都跑
make proto   # .proto → 同目录 .pb.go(buf)
make sqlc    # queries/*.sql → 各自的生成包(pgstore/conv/store/read)
```

生成物全部入库,**构建与运行**不依赖 buf / protoc / sqlc;CI workflow 会安装
并重跑生成器做一致性检查(工作树必须无 diff)。改了定义必须重跑并提交。

数据库访问的分工:**静态语句走 sqlc**(`queries/*.sql`),参数形状无法被
sqlc 推导的语句直接走驱动(`pgstore` 里的 `upsertConvSeq`)。

`sqlc.yaml` 有四条配置,分别生成到 `internal/sequencer/adapter/pgstore/sqlcgen`、
`internal/conv/convgen`、`internal/store/msgstore`、`internal/read/readgen`。分开是因为把不同域的查询
混在一个包里,会让读的一方被迫 import 写的一方的类型。

## 测试

```bash
make test          # go test -race ./...
make ci            # 提交前的完整检查(与 CI 同一份脚本)
```

`make ci` 跑 `scripts/ci.sh`,内容:

- **Go**:gofmt、`proto`/`sqlc` 生成物一致性(重跑生成器后工作树必须无 diff)、
  build、vet、`go test -race`、wire 黄金帧、Go 公共 SDK(独立 module);
- **Rust SDK**:`cargo fmt --check`、`cargo clippy -D warnings`、`cargo test`;
- **Dart/C**:C 头文件语法检查、`dart analyze`、`dart format` 检查、`dart test`。

没装 buf/sqlc/dart 时对应检查会跳过并提示(CI 里 `CI_EXPECT_TOOLS=1`,
缺工具直接失败)。集成测试没配 `PG_TEST_DSN` / `REDIS_TEST_ADDR` 时自动 skip。

CI 在 `.github/workflows/ci.yml`(两个 job 并行:`go` 带真 PG/Redis service,
`sdk` 跑 Rust/Dart);
端到端套件在 `.github/workflows/e2e.yml`(手动或每日一次,起 Docker 中间件后
跑 `e2e` 与 `e2e -s1`)。**注意** `go.mod` 用 `replace ... => ../gwx`,CI 会把
gwx 检出成兄弟目录;gwx 若是私有仓库需要配 `GWX_TOKEN` secret。

- `sequencer`:20+ 个用例,含崩溃重放、僵尸栅栏、去重窗口、快照失败重试、背压。
- `gateway`:用 gwx 的内存引擎驱动 Handler,覆盖认证、顶号、超时关连接。
- `ingress` 的 Service:校验拒绝必须先于投递、oneof 与错误映射(ingressclient 用 bufconn 起真 gRPC)。
- `ingress` 的 Rules:表驱动覆盖每条规则,含「合法单聊不查库」与「状态查询失败必须可重试」。
- `conv` 的 Relay:内存 fake,覆盖重投与幂等(两次投递的 cmid 必须相同)、
  `DeliverPending` 只碰指定会话且按 outbox id 升序。
- `conv` 的同步投递:集成测试,验证状态变更在返回前就把事件推出去、
  推失败不影响操作结果、一次成功的推会清空该会话的积压(按 id 升序)。
- `conv` 的管理接口与 outbox:集成测试,需要 `PG_TEST_DSN`,没配置时 skip。
  权限矩阵逐条验证「被拒绝后状态确实没变」;`TestStateRollsBackWhenOutboxFails`
  把 outbox 表改名制造写入失败,验证状态跟着回滚 —— 这条是 `inTx` 的存在理由。
  `TestSingleOwnerConstraint` 直接改库制造第二个群主,验证唯一索引真的在拦。
- `presence`:十几条集成测试需要 `REDIS_TEST_ADDR`(Redis >= 7.4),没配时 skip。
  覆盖多网关、同网关多连接去重、field TTL 真的过期、续期修复丢失的 field、
  续期不复活已注销的连接。gateway 侧用 fake presence 验证钩子接线。
- `store`:批量写入的幂等(原样重放写 0 行)、分片边界(1200 条跨三个分片)、
  `kind` 原样保留、seq 只在会话内唯一;`decodeRecord` 的表驱动单测覆盖畸形记录。
- `pgstore`:集成测试,同上。

## 文档

文档分三类:**当前实现**随代码更新,**设计/计划**写尚未落地的方案,
**历史快照**保留当时的结论、不再追代码。文档与代码冲突时以代码为准,
改代码的同一个 PR 里同步改文档。完整索引与维护约定见
[`docs/README.md`](docs/README.md)。

**当前实现(随代码更新)**

- [`HANDOVER.md`](HANDOVER.md):总交接。一条消息的完整生命周期、八条易踩规则、
  运维手册、验证边界与待办。**接手的人从这里开始。**
- [`docs/handover-2026-12.md`](docs/handover-2026-12.md):**最近一轮交接**(2026-12)。
  review issue 修复、观测体系、压测基线与瓶颈结论。
- [`docs/seq.md`](docs/seq.md):**定序(seq)设计**。为什么重写 imx、三条不变量、
  恢复/围栏/冲突检测、运维约束与演练清单。**动 sequencer 之前必读。**
- [`docs/sequencer-handover.md`](docs/sequencer-handover.md):定序模块的心智模型、易踩点、运维手册。
- [`internal/sequencer/README.md`](internal/sequencer/README.md):13 条不变量与代码位置对照。
- [`internal/gateway/README.md`](internal/gateway/README.md):接入协议与装配。
- [`docs/observability.md`](docs/observability.md):日志/指标/链路追踪的配置、
  指标清单、trace 传播边界与排查手册。
- [`docs/partitioning.md`](docs/partitioning.md):`conv_msg` 的分区与归档 v3(已实施)。
  热表 64 分区 + 90 天滑动窗口,冷数据进 SeaweedFS,冷读是异步导出。
- [`docs/pushing.md`](docs/pushing.md):大规模群的推送策略(设计 v1,P1 已实施)。
  结论:群规模上限 1 万时,并发化就够了(实测 8.9ms/条),索引方案档 2 以上暂缓;
  2026-12 起 pusher 在批内按 conv 并行(见 `docs/bench.md`),含 SDK 的游标补拉契约。
- [`docs/kinds.md`](docs/kinds.md):`kind` 注册表。每个 kind 的 body、写入方与客户端行为。
- [`docs/business.md`](docs/business.md):业务语义的接入方式(设计 v1,P0–P6 已实施)。
  按「拒绝会不会在会话流里留痕迹」分三类:准入型走同步 hook、语义型只能内建、
  旁路型走 kafka 独立消费组。撤回、已读、bot/通话记录均已落地。
- [`docs/offline-push.md`](docs/offline-push.md):**离线触达契约**。linkx 与
  推送网关之间的 `OfflineEvent`(NATS subject、字段语义、推送网关的职责)。
- [`docs/sdk.md`](docs/sdk.md):**SDK 设计 v2**(核心已实现)。Rust 统一客户端内核
  (Sans-I/O + native 壳/C ABI;wasm 未实施)、Go 服务端接入、
  `linkx.sdk.v1` 控制协议、本地消息库。已实现范围与未做项见文档开头和 §14。
- [`docs/client-completion.md`](docs/client-completion.md):客户端能力完善记录
  (L1–L11 已完成;P5 Web/WASM 未实施)。
- [`docs/style.md`](docs/style.md):代码规范(benchmark / 注释 / 错误 / 生成代码 / 测试)。
- [`docs/bench.md`](docs/bench.md):端到端压测的方法、2026-12 基线与瓶颈结论
  (数字是环境快照,方法可复现)。
- [`e2e/README.md`](e2e/README.md):端到端环境的起法、验的清单。

**设计 / 计划(未实施或部分实施)**

- [`docs/oa-integration.md`](docs/oa-integration.md):OA 接入的契约与阶段二改动清单
  (卡片动作上行、卡片状态下行、成员同步)。**2a(`UpdateCardState`)已实现;
  2b CardAction/webhook、2c SyncConvMembers 待实施**。
- [`docs/web-wasm.md`](docs/web-wasm.md):**Web/WASM(P5)可行性评估**。core
  已可编译 wasm32、网关已支持 wss;wasm 壳与 JS 胶水**未实施**。

**历史快照(不再随代码更新,以当时基线为准)**

- [`docs/review-2026-11.md`](docs/review-2026-11.md):2026-11 全量复核报告
  (基线 `0a120fe`)。
- [`docs/review-2026-11-issues.md`](docs/review-2026-11-issues.md):复核问题清单。
  49 条 issue 已在 2026-12 全部处理(其中 3 条部分完成),完成情况以
  [`docs/handover-2026-12.md`](docs/handover-2026-12.md) 为准。
- [`docs/review-2026-11-verification.md`](docs/review-2026-11-verification.md):
  复核结论的逐条验证(哪些成立、哪些需要修正、哪些不成立)。

## 工作区

本模块在 `/Users/shen/plsenp/go.work` 的 `use` 列表里,`github.com/plsenp/gwx`
由 workspace 的 `replace` 指向本地 `../gwx`。单独 clone 时需要自己加 replace。
