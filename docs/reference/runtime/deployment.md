---
id: runtime-deployment
title: 部署形态与端口
type: reference
status: active
area: platform, ops
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: runbook-deploy, architecture, runtime-observability
---

# 部署形态与端口

> TL;DR:形态 A 是 `gateway + core` 两个进程,形态 B 是
> `gateway / ingress / sequencer / store / pusher` 五个进程;两种形态依赖同一套
> Kafka + PG + NATS + Redis,gateway 配置零差异。打包只减进程,不减中间件。
> 适用:部署与容量规划 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 形态 A 的 `core` 内嵌 sequencer、store 消费者与 pusher;形态 B 各自独立,可单独扩缩容。
- gateway 在两种形态下都监听 `:8080` 长连接、`:9091` 推送 gRPC;`core_addr` 指向
  core 或 ingress 的 `:9090`,切换只动 core 侧。
- `pusher.enabled` 默认开启,core 因此**硬依赖** `redis.addr`;不推送的部署显式置
  false,Redis 才不是必需。
- 三个消费组必须不同:`linkx-sequencer` / `linkx-store` / `linkx-pusher`。
- 两个 Kafka topic 分区数必须相同(64):`raw` 与 `kafka-seq`。

## 细节

### 形态对照

| | 形态 A(小规模) | 形态 B(大规模) |
|---|---|---|
| gateway | 独立进程 | 独立进程 |
| ingress / sequencer / conv / history / store / pusher | 一个 `core` 进程 | 各自独立 |
| 对网关的入口面(Send / 历史 / 会话管理) | `core` 里 | `cmd/ingress` |
| sequencer | `core` 里 | `cmd/sequencer` |
| store 消费者 | `core` 里(`store.enabled`) | `cmd/store` |
| pusher | `core` 里(`pusher.enabled`) | `cmd/pusher` |

**打包不减中间件。** 形态 A 仍然要 Kafka + PG + NATS + Redis;模块之间仍走 Kafka 和
NATS,不做内存直连——否则 A 和 B 的行为会分叉。

**从 A 迁到 B**:独立 store / pusher 沿用与 core 内相同的消费组
(`linkx-store` / `linkx-pusher`),已提交 offset 与 sequencer 检查点天然连续,
切换期间的消息不会漏。gateway 的 `core_addr` 改指 ingress 即可。

### 端口

| 进程 | 端口 | 用途 |
|---|---|---|
| `cmd/core` | 9090 | gRPC:IngressService + ConvService + HistoryService + ReadService + ProfileService |
| `cmd/ingress` | 9090 | 同上,形态 B 的入口面,与 core 二选一 |
| `cmd/core` / `cmd/ingress` | 9290 | AdminService(只读管理查询;配了 `admin_listen` 才启动) |
| `cmd/core` / `cmd/ingress` | 9095 | 冷读导出下载 HTTP(配了对象存储与 `cold_http.addr` 才启动) |
| `cmd/gateway` | 8080 | 长连接(对客户端) |
| `cmd/gateway` | 9091 | GatewayPushService(对 pusher) |
| `cmd/media` | 8200 | 媒体上传/下载 HTTP |
| `cmd/sequencer` / `cmd/store` / `cmd/pusher` / `cmd/archiver` | 无 | 纯消费者/批处理,只出不进 |
| 各进程(配了 `obs.metrics.listen`) | 59701–59708 | `/metrics`、`/healthz`、`/readyz` |

e2e 的中间件端口全在 5xxxx 段:PG 55432 / Redis 56379 / NATS 54222 / Kafka 57909 /
SeaweedFS S3 58333 / master 59333;authmock gRPC 9100、管理 9101;gateway2
8081/9092。生产地址全部来自各进程配置,不要复用这些默认值。

`gateway_addr` 要填成 pusher 能拨到的 `host:port`,**端口必须与 `grpc_listen` 一致**;
它被写进 Redis,pusher 拿到什么就拨什么。填 `127.0.0.1` 会让推送打回自己,填
`0.0.0.0` 会拨到不存在的目标;启用 Redis 却没填、或填了不带端口的值,gateway
启动时拒绝。

### 中间件与 topic

| 项 | 要求 |
|---|---|
| PostgreSQL | 业务表 + `conv_msg` 分区(迁移 `0007` 起);迁移必须用 `./scripts/migrate.sh`,按文件名升序执行 |
| Kafka | 2 个 topic,分区数相同(64):`raw`(`message.timestamp.type=LogAppendTime`,`cleanup.policy=delete`)、`kafka-seq` |
| NATS | ingress 等 seq 回复的加速通道;丢了客户端重试并靠去重拿回原 seq |
| Redis | 在线状态(presence)与认证缓存;presence 要求 Redis ≥ 7.4(`HEXPIRE`) |
| 对象存储 | 冷归档与导出(SeaweedFS / S3 兼容);不启用冷读可不配 |

消费组:

| 消费者 | 消费组 | 起点 |
|---|---|---|
| sequencer | `linkx-sequencer` | raw(按检查点) |
| store | `linkx-store` | `AtStart`(历史必须补齐) |
| pusher | `linkx-pusher` | `AtEnd`(不重推历史) |

三个组**必须不同**。共用一个组会让它们互相抢分区:store 拿到一半、pusher 拿到另一半,
两边都缺数据且不报错。core 内嵌多消费者时 `wire.ValidateConsumerGroups` 会做启动校验;
形态 B 各进程看不到对方,只能靠部署模板与 e2e 保证。

### 启动顺序与配置要点

1. 起中间件,跑迁移(`./scripts/migrate.sh "$PG_DSN"`),建 topic。
2. 形态 A:先 `core`,再 `gateway`;形态 B:先 `ingress` / `sequencer` / `store` /
   `pusher`,再 `gateway`。
3. `instance_id` 每个 core / sequencer 实例必须不同;它是 kafkarun 的静态成员 ID,
   用于重启后保住分区归属、避免 rebalance。
4. 开发可用 `tokens` 静态表;生产用 `auth_service.addr`。两者互斥,同时配或都不配
   都是启动错误。`profile=prod` 时 gateway 缺 TLS 配置直接拒绝启动。
5. `media` 没有内置 TLS,prod 时必须显式 `behind_tls_proxy=true`,由前置代理终止 TLS。
6. 每个进程的 `obs.metrics.listen` 必须唯一;不配则不开指标端口。

gateway 的 TLS 行为、presence 写入与推送接口细节见
[网关接入协议](../gateway/protocol.md);认证缓存与 `gateway_addr` 约束也在那篇。

### 关停顺序

- **core**:先停 gRPC(不再接新消息)→ 等在途请求 → 停 sequencer(做最终快照)→
  关 ingress 与连接。
- **gateway**:先 `GracefulStop` 推送端口,再排空长连接。反过来会让排空期间每次
  `Push` 都把 uid 记成 `offline`,监控凭空多出一批「presence 脏了」。
- **cmd/store**:纯消费者。cancel 后未提交的那批下次启动重放,主键去重兜住。
- **cmd/pusher**:同上,offset 是整批 barrier 之后单点提交;未提交的批次重放会重复
  推送,客户端按 `(conv, seq)` 去重。

### 已知边界

- 没有**消息速率**限流;连接数配额有(`MaxUnauth*` / `MaxAuthed*`),见网关协议。
- 服务间身份用 `internal/caller` 令牌,不是 mTLS;只有令牌,没有证书身份。
- 网关证书不热更新,轮换靠滚动重启。
- ingress 的后台撤回限 90 天热窗口,更早的归档消息撤不了。

## 验证

```bash
# 两种形态各自跑同一套 52 条端到端断言
cd e2e && ./bin/e2e

# 端口与健康
curl -s http://127.0.0.1:59701/healthz
curl -s http://127.0.0.1:59701/readyz
```

部署后至少确认:gateway `:8080` 可握手(TLS 时用 `openssl s_client`)、`:9091` 对
pusher 可达、Redis 里 `online:<uid>` 的 value 等于 `gateway_addr`、三个消费组的 lag
都在下降。完整步骤见 [部署手册](../../runbooks/deploy.md),环境细节见
[端到端验证](../../runbooks/e2e.md)。

## 相关

- [部署手册](../../runbooks/deploy.md)
- [系统架构](../../overview/architecture.md)
- [可观测性](observability.md)
- [网关接入协议](../gateway/protocol.md)
