---
id: runbook-e2e
title: 端到端验证
type: runbook
status: active
area: ops, testing
owners: shen
updated: 2026-12-04
review_after: 2027-06-04
related: runbook-deploy
---

# 端到端验证

> TL;DR:两种部署形态 × 五个中间件,标准套件 52 条断言;归档套件 25 条,
> 多网关/崩溃 16 条,rebalance 18 条。重跑必须先 `reset.sh`,网关一律启用 TLS。
> 适用:发版前验证与本地联调 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 形态 A(core + gateway)与形态 B(ingress / sequencer / store / pusher / gateway)
  跑**同一套断言**;形态换的只是进程边界,行为不应有差别。
- 标准套件验的是单元测试覆盖不到的那层:协议在两端解释是否一致、异步时序、配置装配。
- 一次 e2e 要起五个中间件与最多五个进程,几分钟起步,不在每个 PR 的必跑路径;
  CI 每日定时 + 手动触发。
- 重跑必须 `reset.sh`:固定 `conv_id` / `uid`、残留成员关系、raw offset 都会让断言
  失去意义。

## 步骤

### 1. 起中间件

```bash
cd e2e
docker compose up -d

# Kafka 要十几秒才 accept 连接
until docker exec linkx-e2e-kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:29092 --list >/dev/null 2>&1; do sleep 2; done
```

五个中间件:PG / Redis(≥7.4)/ NATS / Kafka(KRaft)/ SeaweedFS。端口都在 5xxxx 段,
避免和本机 dev 服务撞。

### 2. 编译

```bash
go build -o bin/core      ../cmd/core
go build -o bin/gateway   ../cmd/gateway
go build -o bin/ingress   ../cmd/ingress
go build -o bin/sequencer ../cmd/sequencer
go build -o bin/store     ../cmd/store
go build -o bin/pusher    ../cmd/pusher
go build -o bin/authmock  ../cmd/authmock
go build -o bin/media     ../cmd/media
go build -o bin/e2e       .
go build -o bin/archiver  ../cmd/archiver   # 归档专项才需要
```

### 3. 建表、建 topic、生成证书

```bash
./reset.sh --keep
```

`reset.sh` 做三件事:建表 + 建 topic(64 分区,`LogAppendTime`)、清空 SeaweedFS 的
`linkx-cold` bucket、末尾跑 `gencert.sh` 生成网关自签证书(`tls/`,不进 git)。
不带 `--keep` 会先 `killall` core / gateway / ingress / sequencer / store / pusher /
archiver。

**重跑必须 reset**:PG 里的 sequencer 检查点被清掉后,sequencer 会从 raw offset 0
重新消费,旧 raw 记录会被当成新消息重新分配 seq;所以它连 topic 一起重建。

### 4. 形态 A:两个进程

```bash
./bin/authmock -config authmock.json   # 认证服务参考实现
./bin/media    -config media.json      # 上传 → 发消息 → 下载用例依赖
./bin/core     -config core.json       # 内嵌 store 消费者与 pusher
./bin/gateway  -config gateway.json
```

core 的 `pusher.enabled` 默认开启,因此 `core.json` 必须配 `redis.addr`;不推送的
部署才显式置 false。

### 5. 形态 B:五个进程

```bash
# core 不起;authmock / media 沿用形态 A 起的
./bin/ingress   -config ingress.json    # Send / 历史 / 会话管理,网关的下游
./bin/sequencer -config sequencer.json
./bin/store     -config store.json
./bin/pusher    -config pusher.json
./bin/gateway   -config gateway.json   # core_addr 指向 ingress:9090
```

两种形态的 gateway 配置相同,`core_addr` 都指向 `:9090`(core 或 ingress 提供)。sequencer / store / pusher
无监听端口,纯消费。

### 6. 跑标准套件(52 条)

```bash
./bin/e2e
```

覆盖:建群/加人、事件 seq 先于消息、双向推送、历史=事件+消息、权限拒绝、单聊不落
conv 表但历史可读、同 cmid 幂等、FORWARD 补缺口、连续 10 条 seq 无空洞、limit=3
翻页到 seq=1、4 条 20KB 触发帧预算截断(截断方向必须保留最新的)。

### 7. 可选专项套件

| 命令 | 断言数 | 前提 / 验什么 |
|---|---|---|
| `./bin/e2e -s1` | — | 标准拓扑;群成员列表、批量资料、改名/公告与权限映射 |
| `./bin/e2e -offline` | — | 标准拓扑;收件人离线时 NATS 离线事件字段、上线后不再发、撤回不触达 |
| `./bin/e2e -multi` | 16 | 额外 gateway2(8081/9092)与 sequencer;双网关路由、`kill -9` 隔离与恢复、pushclient drop 语义 |
| `./bin/e2e -rebalance` | 18 | 形态 B 五进程;pusher/store 扩缩容、`kill -9` 分区交接、交接窗口零丢失 |
| `./bin/e2e -archive -pg <dsn>` | 25 | 标准拓扑 + archiver export;热表 → 对象存储 → 异步导出 → HTTP 下载 → 过期/GC |
| `./bin/e2e -audit` | — | core + gateway 或形态 B;业务消费组独立消费且不影响推送 |
| `./bin/e2e -revoke` | 9 | core + gateway 或形态 B;热区撤回全链路;**不可重跑** |
| `./bin/e2e -admin` | 10 | 管理端撤回权限边界与语义 |
| `./bin/e2e -service` | 11 | `SendAsService`:bot / 通话记录授权模型 |
| `./bin/e2e -read` | 13 | 已读指针单调前进、未读数、权限、单聊分支 |

专项套件大多要求先 `reset.sh`;`-revoke` 用固定 cmid,重跑会命中上一轮去重,必须
重新 reset。归档套件会改库把 `ts` 挪老,所以要多传 PG 地址。

### 8. 端口速查

| 组件 | 端口 |
|---|---|
| PostgreSQL | 55432 |
| Redis | 56379 |
| NATS | 54222 |
| Kafka | 57909 |
| SeaweedFS S3 / master | 58333 / 59333 |
| core 或 ingress gRPC | 9090 |
| gateway 长连接 | 8080 |
| gateway 推送 gRPC | 9091 |
| gateway2 长连接 / 推送 | 8081 / 9092 |
| authmock gRPC / 管理 | 9100 / 9101 |
| media HTTP | 8200 |
| admin gRPC | 9290 |
| 指标/健康 | 59701–59708(按进程) |

### 9. 时序与 TLS

- 网关**一律启用 TLS**:客户端跳证书验证,验的是链路加密与协议共存,PKI 归
  `crypto/tls`。单测看不到这一段(内存引擎不经过 std 监听器)。
- `SendAck` 只代表定序;store 落库与 pusher 推送是并行消费者。收到推送时消息不一定
  已在历史里,`e2e/client.go` 的 `historyUntil` 会轮询等落库追平。
- 手工验 presence:`./bin/e2e -hold 40s`,期间看 `online:<uid>`;连接关闭后 key 立刻
  消失,`kill -9` 网关后约 12s(TTL 10s)兜底清掉。

## 验证

- 标准套件输出全绿,且进程退出码为 0;任一断言失败先看是形态 A 还是 B,再对照
  [排障手册](incident.md) 的分层。
- 专项套件按上表前提起够进程;`-multi` / `-rebalance` 会托管并 kill 子进程,不要在
  生产或共享环境跑。
- 归档套件确认 `older=ARCHIVED` → 导出 `READY` → HTTP 下载解压一致 → `EXPIRED`,
  以及 GC 后对象删除、行保留、下载 410。

## 相关

- [部署手册](deploy.md)
- [部署形态与端口](../reference/runtime/deployment.md)
- [排障手册](incident.md)
