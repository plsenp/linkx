# linkx

IM / 游戏向的长连接消息接入链路:长连接网关 → 消息服务 → Kafka → 定序 →
存储/推送。代码在 `internal/`,公共契约在 `proto/` 与 `sdk/`。

**文档入口:[按角色读](docs/INDEX.md) ｜ [文档系统](docs/README.md)**

| 我是 | 从这开始 |
|---|---|
| 接手 / 改代码 | [开发者入口](docs/start/developer.md) |
| 运维 / 排障 | [运维入口](docs/start/operator.md) |
| 外部接入(OA/SDK) | [接入入口](docs/start/integrator.md) |
| 产品 / 管理 | [产品入口](docs/start/product.md) |

## 架构

```
客户端
  │  WS / 裸 TCP
  ▼
gateway ──gRPC──> core(形态 A)
   │
   ├─ ingress   校验 + 写 raw(64 分区, key = conv_id)
   ├─ conv      会话状态 + outbox relay
   ├─ sequencer 去重 + 会话内 seq(raw → kafka-seq)
   ├─ store     kafka-seq → conv_msg
   ├─ history   历史分页 + 冷读导出
   ├─ read      已读位置 + 会话列表
   ├─ profile   用户资料投影
   └─ pusher    下行推送(kafka-seq 的读者,Redis 路由)
         │
   raw ──┴──> kafka-seq

gateway ──> Redis(online:<uid>)──> pusher 按网关路由
```

详细架构见 [`docs/overview/architecture.md`](docs/overview/architecture.md),
消息生命周期见 [`docs/overview/message-lifecycle.md`](docs/overview/message-lifecycle.md)。

## 两种部署形态

| | 形态 A(小规模) | 形态 B(大规模) |
|---|---|---|
| gateway | 独立进程 | 独立进程 |
| ingress / conv / sequencer / history / read / profile | 一个 `core` 进程 | 各自独立 |
| store / pusher | core 内嵌 | `cmd/store` / `cmd/pusher` |
| 网关下游地址 | `core_addr` → core | `core_addr` → ingress |

**打包不减中间件**:形态 A 仍然需要 Kafka + PG + NATS + Redis;模块之间仍走
Kafka 与 NATS,不做内存直连。入口服务装配只有一份,在 `internal/wire`。
详见 [`docs/reference/runtime/deployment.md`](docs/reference/runtime/deployment.md)。

## 快速启动

```bash
# 1. 建表(迁移 runner 按文件名升序执行,重复执行自动跳过)
./scripts/migrate.sh "$PG_DSN"
```

### 形态 A:两个进程

```bash
cd cmd/core
cp config.example.json core.json          # 改 pg_dsn / kafka / nats / instance_id / redis
go run . -config core.json

cd cmd/gateway
cp config.example.json gateway.json       # 改 core_addr / tokens / gateway_addr / redis
go run . -config gateway.json
```

### 形态 B:五个进程

```bash
cd cmd/ingress
cp config.example.json ingress.json       # 改 pg_dsn / kafka / nats
go run . -config ingress.json

cd cmd/sequencer
cp config.example.json sequencer.json     # 多实例时 instance_id 必须不同
go run . -config sequencer.json

cd cmd/store
cp config.example.json store.json
go run . -config store.json

cd cmd/pusher
cp config.example.json pusher.json        # 改 kafka / pg / redis / nats_url
go run . -config pusher.json

cd cmd/gateway
cp config.example.json gateway.json       # core_addr 指向 ingress 的 gRPC 端口
go run . -config gateway.json
```

`instance_id` 必须每个 core 实例不同;`tokens` 是开发用静态 token 表,生产换成
认证服务(`auth_service`)。`gateway_addr` 要填成 pusher 能拨到的 `host:port`。

本地完整环境(含 Kafka/PG/Redis/NATS/SeaweedFS)和断言套件见
[`docs/runbooks/e2e.md`](docs/runbooks/e2e.md)。

## 业务规则

「这个 uid 现在能不能往这个 conv 发消息」由 `ingress.Rules` 判定,按顺序:

| # | 规则 | 状态来源 | 拒绝码 |
|---|---|---|---|
| 1 | 未被全局封禁 | `user_ban` | `BLOCKED` |
| 2 | 单聊:必须是双方之一 | 由 `conv_id` 推导 | `NOT_IN_GROUP` |
| 3 | 群存在且未解散 | `conv.state` | `CONV_NOT_FOUND` |
| 4 | 在群 | `conv_member.state = 1` | `NOT_IN_GROUP` |
| 5 | 未被禁言 | `conv_member.muted_until` | `MUTED` |

三条设计决定:

- **退群 / 被踢不删行**,只改 `state`(2=退群 3=被踢),保留审计;
- **禁言是截止时间戳**,到期自动解除;`user_ban` 同理;
- **单聊不落库**;任何两人之间都可以发消息,合法性来自「你是双方之一」。

详细规则、角色、outbox 写入路径见
[`docs/reference/messaging/business.md`](docs/reference/messaging/business.md)。

## 已知限制(摘要)

- 已拿到 seq 但 ack 丢失后用户退群,重发同一条会被拒(窗口 = 客户端重试窗口);
- 校验不缓存,每条消息查 1~2 次 PG;加缓存要解决跨实例失效;
- 权限判定有 TOCTOU 窗口(读 actor 角色与写入不在同一事务);
- 群主不能直接退群,必须先 `TransferOwner`;
- 拉历史没有本地缓存;热点会话翻页会反复读同一段;
- 服务间身份用令牌,不是 mTLS;网关不支持客户端证书;
- pusher 同会话仍然串行,单会话大群扇出尚未单独压测;
- 推送可能早于落库;补缺口要再确认一次。

完整清单与理由见
[`docs/reference/messaging/business.md`](docs/reference/messaging/business.md)、
[`docs/reference/messaging/pushing.md`](docs/reference/messaging/pushing.md)、
[`docs/reference/gateway/protocol.md`](docs/reference/gateway/protocol.md)。

## 依赖

- **Kafka**:raw 与 kafka-seq 各 64 分区,分区数必须一致;raw 需要
  `message.timestamp.type=LogAppendTime`、`cleanup.policy=delete`、保留 ≥72h。
- **PostgreSQL**:`migrations/` 全部表,按文件名升序执行 + 64 行分区 seed。
- **NATS**:sequencer 回 seq + pusher 订阅已读回执;pusher 需要 `nats_url`。
- **Redis(≥ 7.4)**:在线状态,写端需要 `HEXPIRE`;不配 `redis.addr` 则网关
  不参与在线状态。读端 pusher 必填。

## 开发与测试

```bash
make gen          # proto + sqlc
make test         # go test -race ./...
make ci           # 提交前完整检查(与 CI 同一份脚本)
go run ./tools/docsgen -check   # 文档 frontmatter/链接/索引
```

生成物全部入库,构建与运行不依赖 buf/protoc/sqlc;CI 会重跑生成器做一致性检查。
单独 clone 时 `github.com/plsenp/gwx` 由 `go.mod` 的 `replace` 指向 `../gwx`,
需要把 gwx 放到兄弟目录。

## 文档

- [`docs/INDEX.md`](docs/INDEX.md):全部条目,按类型/领域/状态过滤;
- [`docs/issues/INDEX.md`](docs/issues/INDEX.md):本地执行队列(issue 列表)与看板;
- [`docs/README.md`](docs/README.md):文档规范、模板、生成与校验;
- [`.agents/skills/`](.agents/skills/README.md):可复用的文档/issue/开发流程 skill;
- [`docs/archive/`](docs/archive/README.md):重构前原文与历史快照。
