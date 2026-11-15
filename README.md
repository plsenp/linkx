# linkx

IM / 游戏向的长连接消息接入链路:长连接网关 → 消息服务 → Kafka → 定序 → 存储/推送。

```
客户端
  │  WS / 裸 TCP
  ▼
gateway ──gRPC──> core(形态 A)
                    ├─ ingress   校验(前置) + 写 raw(64 分区, key = conv_id)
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

gateway 的 `Sender` 接口在两种形态下完全一致,只换地址。`MessageService` 的
proto 由 `cmd/core` 与 `cmd/ingress` 各实现一份。

**打包不减中间件**:形态 A 仍然需要 Kafka + PG + NATS。少的是进程数,不是依赖;
模块之间仍然走 Kafka 与 NATS,不做内存直连——否则 A 和 B 的行为会分叉。

## 目录

| 目录 | 内容 | 状态 |
|---|---|---|
| `gateway/` | 长连接接入:认证、协议、ack、心跳 | 可用,无下行推送 |
| `ingress/` | `IngressService`:校验 → 写 raw → 等 seq | 可用,校验待接 |
| `ingressclient/` | 把 `IngressService` 包成 `gateway.Sender` | 可用 |
| `sequencer/` | 每个 raw 分区一个 worker:去重 + seq 分配 | 可用 |
| `deliver/` | 投递请求/结果的数据结构(切断反向依赖) | 可用 |
| `proto/` | 协议定义的唯一来源(protobuf + buf) | 可用 |
| `migrations/` | sequencer 的 PG 表结构与分区 seed | 可用 |
| `cmd/gateway/` | 接入进程 | 可用 |
| `cmd/core/` | 形态 A:ingress + sequencer | 可用 |
| `cmd/ingress/` | 形态 B | **未实现** |
| `cmd/sequencer/` | 形态 B | **未实现** |
| `cmd/store/` | 落库 | **未实现** |
| `cmd/pusher/` | 下行推送 | **未实现** |

## 依赖

- Kafka:raw 与 kafka-seq 各 64 分区,分区数必须一致。raw 需要
  `message.timestamp.type=LogAppendTime`、`cleanup.policy=delete`、保留 ≥72h。
- PostgreSQL:`migrations/` 里的三张表 + 64 行 seed。
- NATS:sequencer 用它把 seq 回给 ingress。**只是加速通道**,丢了不影响正确性
  (客户端会重试并命中去重)。

## 跑起来

```bash
# 1. 建表
psql "$PG_DSN" -f migrations/0001_init.sql
psql "$PG_DSN" -f migrations/0002_seed_partitions.sql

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

## 代码生成

```bash
make gen     # proto + sqlc 都跑
make proto   # .proto → 同目录 .pb.go(buf)
make sqlc    # queries/*.sql → sequencer/adapter/pgstore/sqlcgen/
```

生成物全部入库,构建与 CI 不依赖 buf / protoc / sqlc。改了定义必须重跑并提交。

数据库访问的分工:**静态语句走 sqlc**(`queries/seq.sql`),参数形状无法被
sqlc 推导的语句直接走驱动(`store.go` 里的 `upsertConvSeq`)。

## 测试

```bash
go test -race ./...
```

- `sequencer`:15 个用例,含崩溃重放、僵尸栅栏、去重窗口、快照失败重试。
- `gateway`:用 gwx 的内存引擎驱动 Handler,覆盖认证、顶号、超时关连接。
- `ingress` 的 Service:校验拒绝必须先于投递、oneof 与错误映射(ingressclient 用 bufconn 起真 gRPC)。
- `pgstore`:集成测试,需要 `PG_TEST_DSN`,没配置时 skip。

## 文档

- [`STYLE.md`](STYLE.md):代码规范(benchmark / 注释 / 错误 / 生成代码 / 测试)。
- [`sequencer/HANDOVER.md`](sequencer/HANDOVER.md):定序模块的心智模型、易踩点、运维手册。
- [`sequencer/README.md`](sequencer/README.md):九条不变量与代码位置对照。
- [`gateway/README.md`](gateway/README.md):接入协议与装配。

## 工作区

本模块在 `/Users/shen/plsenp/go.work` 的 `use` 列表里,`github.com/plsenp/gwx`
由 workspace 的 `replace` 指向本地 `../gwx`。单独 clone 时需要自己加 replace。
