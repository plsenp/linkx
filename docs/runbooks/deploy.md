---
id: runbook-deploy
title: 部署手册
type: runbook
status: active
area: ops
owners: shen
updated: 2026-12-04
review_after: 2027-06-04
related: runtime-deployment, runbook-e2e, runbook-alerts
---

# 部署手册

> TL;DR:先跑迁移,再起中间件与进程;形态 A 两进程、形态 B 五进程,gateway 在两种
> 形态下配置相同。生产必须配 TLS,`pusher.enabled=false` 时 core 才不依赖 Redis。
> 适用:测试/预发/生产部署 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- **迁移必须用 runner**:`./scripts/migrate.sh "$PG_DSN"`,不要手写 for 循环。
- **topic 先建好**:`raw` 与 `kafka-seq` 都必须 64 分区,`raw` 用 `LogAppendTime`。
- **gateway 只连 `core_addr`**:形态 A 指 core,形态 B 指 ingress,地址都是 `:9090`。
- **生产 TLS 是硬要求**:`profile=prod` 时 gateway 缺证书直接拒绝启动。
- 部署后先看健康端点和消费组 lag,再放流量。

## 步骤

### 1. 前置检查

| 依赖 | 检查 |
|---|---|
| PostgreSQL | 可连接;迁移表 `schema_migrations` 可写 |
| Kafka | 可创建/读取 topic;broker 数满足副本要求 |
| NATS | 可连接;ingress 等 seq 回复依赖它 |
| Redis | **≥ 7.4**(presence 需要 `HEXPIRE`);确认 `addr/db/key_prefix` |
| 对象存储 | 只在启用冷归档/导出时需要;确认 bucket 与凭据 |
| 证书 | gateway 的 `cert_file` / `key_file` 已就位且可读 |

`profile=prod` 的部署还要确认:media 前置 TLS 代理并置 `behind_tls_proxy=true`;
gateway 的 `tls.cert_file` / `tls.key_file` 两个都配。

### 2. 跑迁移

```bash
./scripts/migrate.sh "$PG_DSN"
```

迁移按文件名升序执行,已应用版本记在 `schema_migrations` 里,重复执行自动跳过。
不要手写循环:`0007` 的分区子表不可重跑,而漏掉之后的文件不会在启动时报错,只会
在运行时表现为「插入失败」或「功能不可用」。

### 3. 建 topic

| topic | 要求 |
|---|---|
| `raw` | 64 分区;`message.timestamp.type=LogAppendTime`;`cleanup.policy=delete` |
| `kafka-seq` | 64 分区,与 `raw` 分区数**必须相同** |

分区数不同会让 sequencer 的「分区号一一对应」假设失效。三个消费组
`linkx-sequencer` / `linkx-store` / `linkx-pusher` 必须不同。

### 4. 形态 A:core + gateway

```bash
cd cmd/core
cp config.example.json core.json
# 改 pg_dsn / kafka / nats / instance_id / redis
go run . -config core.json

cd ../gateway
cp config.example.json gateway.json
# 改 core_addr / tokens 或 auth_service / gateway_addr / redis / tls
go run . -config gateway.json
```

- `core` 的 `store.enabled` / `pusher.enabled` 默认开启;pusher 默认开启意味着
  `redis.addr` 是硬依赖,缺了 core 拒绝启动。确定不推送时显式置 false。
- `gateway_addr` 填 pusher 能拨到的 `host:port`,**端口等于 `grpc_listen`**(默认 9091)。

### 5. 形态 B:五个进程

回到仓库根,每个进程复制并修改自己的 `config.example.json`:

```bash
go run ./cmd/ingress   -config ingress.json     # 对网关的入口面,监听 9090
go run ./cmd/sequencer -config sequencer.json   # instance_id 每个实例不同
go run ./cmd/store     -config store.json       # 纯消费者,无端口
go run ./cmd/pusher    -config pusher.json      # 纯消费者,无端口
go run ./cmd/gateway   -config gateway.json     # core_addr 指向 ingress:9090
```

- `sequencer` 多实例时 `instance_id` 必须各不相同,否则分区归属会互相顶掉。
- `store` / `pusher` 沿用 `linkx-store` / `linkx-pusher`,从形态 A 迁移时 offset 连续。
- gateway 配置与形态 A 相同;`core_addr` 仍指向 `:9090`(由 ingress 提供)。

### 6. 指标与健康端点

给每个进程配唯一的 `obs.metrics.listen`(e2e 用 59701–59708):

```bash
curl -s http://127.0.0.1:59701/healthz
curl -s http://127.0.0.1:59701/readyz
curl -s http://127.0.0.1:59701/metrics | head
```

端口由 `Setup` 预绑定,地址非法/端口占用会在启动期失败,不会出现「进程起来了但
`/metrics` 404」。启动日志应出现 `metrics listening`。

### 7. 验证一条消息

1. 客户端用 `CMD_AUTH` 认证,确认收到 `CMD_AUTH_OK{uid}`。
2. 发一条 `CMD_SEND`,确认 `CMD_SEND_ACK{seq}`。
3. 确认收件人收到 `CMD_PUSH`;发送者自己的其他端也应收到。
4. 检查 Redis:`HVALS online:<uid>` 等于 `gateway_addr`。
5. 检查 `linkx_kafka_consumer_lag_group` 在下降,`linkx_store_stored_total` 增长。

### 8. 灰度与回滚

- 改 gateway 只影响接入面:先停一个新实例验证 TLS/认证,再滚动替换。
- 改 core / ingress 的配置要同步 `auth.callers` 白名单;漏配的表现是
  `Unauthenticated` 或群管理 `FORBIDDEN`,不是静默降级。
- 回滚代码前先确认迁移是否已应用;已应用的迁移不要手工回退,用新的迁移修复。

### 9. 关停顺序

- **core**:停 gRPC → 等在途请求 → 停 sequencer(最终快照)→ 关 ingress。
- **gateway**:先 `GracefulStop` 推送端口,再排空长连接,避免关停期间推送被记成
  `offline`。
- **store / pusher**:直接 cancel,未提交批次下次启动重放;store 靠主键幂等,
  pusher 靠客户端 `(conv, seq)` 去重。

## 验证

- 两种形态各自跑同一套 52 条断言:`cd e2e && ./bin/e2e`。步骤见
  [端到端验证](e2e.md)。
- 生产/预发没有 e2e 环境时,至少手工验:认证、发送 ack、对端推送、拉历史、重启
  gateway 后客户端重连、Redis presence 清理。
- 观察 24 小时:`linkx_outbox_dead_total`、`linkx_store_insert_permanent_errors_total`、
  `linkx_pusher_dead_total` 必须为 0;阈值与处置见 [告警手册](alerts.md)。

## 相关

- [部署形态与端口](../reference/runtime/deployment.md)
- [端到端验证](e2e.md)
- [告警手册](alerts.md)
- [可观测性](../reference/runtime/observability.md)
