# linkx

IM / 游戏向的长连接消息接入链路:长连接网关 → Kafka → 定序 → 存储/推送。

```
客户端
  │  WS / 裸 TCP
  ▼
gateway ──── raw topic (key = conv_id, 64 分区) ────> sequencer
  │                                                    │ 去重 + 会话内 seq
  │ NATS reply (seq)                                   ▼
  └────────────────────────────────────────── kafka-seq (64 分区)
                                                       │
                                                       ▼
                                                  store / push
```

## 目录

| 目录 | 内容 | 状态 |
|---|---|---|
| `gateway/` | 长连接接入:认证、上行投递、ack、心跳 | 可用,无下行推送 |
| `ingress/` | 写 raw topic + 等 sequencer 的 seq 回复 | 可用,缺端到端测试 |
| `sequencer/` | 每个 raw 分区一个 worker:去重 + seq 分配 | 可用,`cmd/` 待补 |
| `proto/` | 协议定义的唯一来源(protobuf + buf) | 可用 |
| `migrations/` | sequencer 的 PG 表结构与分区 seed | 可用 |
| `cmd/gateway/` | 接入进程入口 | 可用 |
| `cmd/sequencer/` | 定序进程入口 | **未实现** |
| `cmd/pusher/` | 下行推送进程 | **未实现** |

## 依赖

- Kafka:raw 与 kafka-seq 各 64 分区,分区数必须一致。raw 需要
  `message.timestamp.type=LogAppendTime`、`cleanup.policy=delete`、保留 ≥72h。
- PostgreSQL:`migrations/` 里的三张表 + 64 行 seed。
- NATS:sequencer 用它把 seq 回给 gateway。**只是加速通道**,丢了不影响正确性
  (客户端会重试并命中去重)。

## 跑起来

```bash
# 1. 建表
psql "$PG_DSN" -f migrations/0001_init.sql
psql "$PG_DSN" -f migrations/0002_seed_partitions.sql

# 2. 接入层
cd cmd/gateway
cp config.example.json gateway.json   # 改 kafka_brokers / nats_url / tokens
go run . -config gateway.json
```

`tokens` 是开发用的静态 token 表(token → uid)。生产要换成签名校验,但
`gateway.Authenticator` 接口不变。

## 协议

客户端走 WebSocket 或裸 TCP。外层帧由 gwx 的 LengthField codec 定义
(4B 总长 + 1B ver + 1B cmd + 4B seq + 1B extLen + ext + payload),
payload 是 protobuf,message 类型由帧头 Cmd 决定。

协议定义在 [`proto/linkx/gateway/v1/gateway.proto`](proto/linkx/gateway/v1/gateway.proto),
`.pb.go` 就地生成在同目录并入库;改完跑 `make proto`。命令、错误码、协议版本见
[`gateway/README.md`](gateway/README.md)。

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
- `ingress`:只有回复派发的单测;Kafka/NATS 的端到端验证待补。

## 文档

- [`STYLE.md`](STYLE.md):代码规范(benchmark / 注释 / 错误 / 生成代码 / 测试)。
- [`sequencer/HANDOVER.md`](sequencer/HANDOVER.md):定序模块的心智模型、易踩点、运维手册。
- [`sequencer/README.md`](sequencer/README.md):九条不变量与代码位置对照。
- [`gateway/README.md`](gateway/README.md):接入协议与装配。

## 工作区

本模块在 `/Users/shen/plsenp/go.work` 的 `use` 列表里,`github.com/plsenp/gwx`
由 workspace 的 `replace` 指向本地 `../gwx`。单独 clone 时需要自己加 replace。
