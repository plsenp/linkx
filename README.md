# linkx

IM / 游戏向的长连接消息接入链路:长连接网关 → 消息服务 → Kafka → 定序 → 存储/推送。

```
客户端
  │  WS / 裸 TCP
  ▼
gateway ──gRPC──> core(形态 A)
                    ├─ ingress   校验(前置) + 写 raw(64 分区, key = conv_id)
                    │     └─ 读 conv 状态:会话 / 成员 / 封禁
                    ├─ sequencer 去重 + 会话内 seq
                    ├─ store     落库(未实现)
                    └─ pusher    下行推送(未实现)
                          │
                    raw ──┴──> kafka-seq
```

## 两种部署形态

以「可独立部署」为基准划分:

| | 形态 A(小规模) | 形态 B(大规模) |
|---|---|---|
| gateway | 独立进程 | 独立进程 |
| ingress / sequencer / store / pusher | 一个 `core` 进程 | 各自独立 |
| 网关怎么找下游 | `core_addr`(指向 core) | `core_addr`(指向 ingress 服务) |

gateway 的 `Sender` 接口在两种形态下完全一致,只换地址。`IngressService` 的
proto 由 `cmd/core` 与 `cmd/ingress` 各实现一份。

**打包不减中间件**:形态 A 仍然需要 Kafka + PG + NATS。少的是进程数,不是依赖;
模块之间仍然走 Kafka 与 NATS,不做内存直连——否则 A 和 B 的行为会分叉。

## 目录

| 目录 | 内容 | 状态 |
|---|---|---|
| `gateway/` | 长连接接入:认证、协议、ack、心跳 | 可用,无下行推送 |
| `ingress/` | `IngressService`:校验 → 写 raw → 等 seq | 可用 |
| `conv/` | 会话状态:会话 / 成员 / 封禁的唯一写入方 | 可用,无管理接口 |
| `ingressclient/` | 把 `IngressService` 包成 `gateway.Sender` | 可用 |
| `sequencer/` | 每个 raw 分区一个 worker:去重 + seq 分配 | 可用 |
| `deliver/` | 投递请求/结果的数据结构(切断反向依赖) | 可用 |
| `proto/` | 协议定义的唯一来源(protobuf + buf) | 可用 |
| `migrations/` | PG 表结构(sequencer + 会话)与分区 seed | 可用 |
| `cmd/gateway/` | 接入进程 | 可用 |
| `cmd/core/` | 形态 A:ingress + sequencer | 可用 |
| `cmd/ingress/` | 形态 B | **未实现** |
| `cmd/sequencer/` | 形态 B | **未实现** |
| `cmd/store/` | 落库 | **未实现** |
| `cmd/pusher/` | 下行推送 | **未实现** |

## 依赖

- Kafka:raw 与 kafka-seq 各 64 分区,分区数必须一致。raw 需要
  `message.timestamp.type=LogAppendTime`、`cleanup.policy=delete`、保留 ≥72h。
- PostgreSQL:`migrations/` 里的六张表(sequencer 三张 + 会话三张)+ 64 行 seed。
- NATS:sequencer 用它把 seq 回给 ingress。**只是加速通道**,丢了不影响正确性
  (客户端会重试并命中去重)。

## 跑起来

```bash
# 1. 建表
psql "$PG_DSN" -f migrations/0001_init.sql
psql "$PG_DSN" -f migrations/0002_seed_partitions.sql
psql "$PG_DSN" -f migrations/0003_conv.sql

# 2. core:先起,把 gRPC 端口准备好
cd cmd/core
cp config.example.json core.json          # 改 pg_dsn / kafka / nats / instance_id
go run . -config core.json

# 3. gateway
cd cmd/gateway
cp config.example.json gateway.json       # 改 core_addr / tokens
go run . -config gateway.json
```

`instance_id` 必须每个 core 实例不同:它是 kafkarun 的静态成员 ID,用于重启后
保住分区归属、避免 rebalance。

`tokens` 是开发用的静态 token 表(token → uid)。生产要换成签名校验,但
`gateway.Authenticator` 接口不变。

## 协议

分两层:

- **客户端 ↔ gateway**:外层帧由 gwx 的 LengthField codec 定义
  (4B 总长 + 1B ver + 1B cmd + 4B seq + 1B extLen + ext + payload),
  payload 是 protobuf。见 [`proto/linkx/gateway/v1/gateway.proto`](proto/linkx/gateway/v1/gateway.proto)。
  命令、错误码、协议版本见 [`gateway/README.md`](gateway/README.md)。
- **gateway ↔ ingress**:gRPC,见
  [`proto/linkx/ingress/v1/ingress.proto`](proto/linkx/ingress/v1/ingress.proto)。
  业务拒绝走 `SendResponse.error`(正常返回),传输故障走 gRPC status ——
  两者的重试语义不同,不能混。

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

状态的读写都在 [`conv`](conv/):它是**唯一写入方**。别处直接 UPDATE 会让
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
  └─ relay 异步把事件投影到消息流(占一个 seq,出现在时间线)
```

校验读事务提交后的状态,read-your-writes 成立;时间线上的「X 退群」是投影,
晚到不影响正确性。

### 已知限制

- **重试与状态变更的竞态**。消息已拿到 seq 但 ack 丢了,之后用户退群,他重发
  同一条会被拒绝——而那条消息其实已经进了会话流。窗口是客户端重试窗口
  (3s / 15s / 60s)。彻底解决要让 ingress 先查幂等再校验,那需要读 sequencer
  的状态,跨了一次服务边界。当前接受这个窗口。
- **没有缓存**。每条消息查 1~2 次 PG。单实例 1 万 QPS 就是 1~2 万 QPS 的简单
  查询,单机 PG 能扛。加缓存必须同时解决跨实例失效:状态由某个实例写入,
  校验分散在所有实例,否则「退群后还能发消息」的窗口就等于 TTL。
- **没有管理接口**。`conv.Store` 的写方法目前只有集成测试在调,加群/退群/
  禁言还没有 gRPC 入口——那是会话服务,不是投递路径的一部分。


## 代码生成

```bash
make gen     # proto + sqlc 都跑
make proto   # .proto → 同目录 .pb.go(buf)
make sqlc    # queries/*.sql → 各自的 sqlcgen 包(pgstore / conv)
```

生成物全部入库,构建与 CI 不依赖 buf / protoc / sqlc。改了定义必须重跑并提交。

数据库访问的分工:**静态语句走 sqlc**(`queries/*.sql`),参数形状无法被
sqlc 推导的语句直接走驱动(`pgstore` 里的 `upsertConvSeq`)。

`sqlc.yaml` 有两条配置,分别生成到 `sequencer/adapter/pgstore/sqlcgen` 与
`conv/convgen`。分开是因为两套查询混在一个包里,会让 ingress 的校验代码
import sequencer 的类型。

## 测试

```bash
go test -race ./...
```

- `sequencer`:15 个用例,含崩溃重放、僵尸栅栏、去重窗口、快照失败重试。
- `gateway`:用 gwx 的内存引擎驱动 Handler,覆盖认证、顶号、超时关连接。
- `ingress` 的 Service:校验拒绝必须先于投递、oneof 与错误映射(ingressclient 用 bufconn 起真 gRPC)。
- `ingress` 的 Rules:表驱动覆盖每条规则,含「合法单聊不查库」与「状态查询失败必须可重试」。
- `pgstore` / `conv`:集成测试,需要 `PG_TEST_DSN`,没配置时 skip。

## 文档

- [`STYLE.md`](STYLE.md):代码规范(benchmark / 注释 / 错误 / 生成代码 / 测试)。
- [`sequencer/HANDOVER.md`](sequencer/HANDOVER.md):定序模块的心智模型、易踩点、运维手册。
- [`sequencer/README.md`](sequencer/README.md):九条不变量与代码位置对照。
- [`gateway/README.md`](gateway/README.md):接入协议与装配。

## 工作区

本模块在 `/Users/shen/plsenp/go.work` 的 `use` 列表里,`github.com/plsenp/gwx`
由 workspace 的 `replace` 指向本地 `../gwx`。单独 clone 时需要自己加 replace。
