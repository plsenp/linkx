---
id: runtime-bench-method
title: 压测方法与基线
type: reference
status: active
area: performance, ops
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: runtime-observability, runbook-deploy
---

# 压测方法与基线

> TL;DR:压测口径固定为单聊、可复现的最小链路;2026-12 的本机基线是**环境快照**,
> 会随机器/部署变化。长期结论是:串行单连接 ~200 msg/s,并发在 64 对时触顶
> ~3.3k msg/s,pusher 是第一个饱和组件。
> 适用:做性能验证/容量规划的人 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- **先看口径再看数字**:单聊、串行发送、预热一条不计入。串行测的是"单用户视角的
  延迟基线",不是系统吞吐上限。
- **2026-12 基线(本机 OrbStack,形态 A)是环境快照**:200/500/1000 条的单连接
  串行吞吐约 188–199 msg/s,send ack 与 push 的 p50 均约 4.5–4.8ms。
- **并发吞吐随连接数近似线性上升**,64 对(128 连接)时约 3.3k msg/s;push 延迟
  比 ack 恶化得更快,pusher 率先饱和。
- **pusher 水平扩实例有效但收益递减**:1→4 实例吞吐 2656→3749 msg/s,
  push p50 974→396ms;瓶颈随后转移到写路径(ack p50 稳定在 ~220ms)。
- **Kafka producer linger 不是杠杆**:默认 2ms 保持不变,5ms 没有收益;写路径的
  固定成本是 broker produce ack。
- **conv 级并行是目前最有效的单实例优化**:push p50 730→203ms,吞吐
  3.3k→4.0–5.5k msg/s;之后端到端吞吐由 ingress/sequencer 决定。
- **多 broker 在本机显著变慢**(`acks=all` + RF=3 的副本确认),不能据此否定生产
  多 broker,但说明写路径对副本确认成本非常敏感。

## 细节与证据

### 口径

- **单聊 `p:1001:1002`**:不经过群成员查询,排除 `conv_member` 的影响。群消息的
  额外成本(成员/在线查询 + 扇出)要另测。
- **串行发送**:一条 `SendAck` 回来再发下一条。得到的是**单连接串行的下限**,
  不是系统吞吐上限;上限取决于并发连接数、Kafka 分区数、PG 与 pusher 的并行度。
- **send ack 延迟** = 发送 → 收到 `SendAck`(produce raw + 定序 + NATS 回复)。
- **push 延迟** = 发送 → 接收端收到 `Push`(pusher 消费 kafka-seq + 扇出)。
- 预热一条不计入:排除连接建立与缓存冷启动。
- 并发模式(`-bench-conns`)发送端流水线发送、不等 ack,ack/push 在接收侧匹配
  发送时刻算延迟;`-bench-inflight` 模拟真实客户端窗口。

### 复现

```bash
cd e2e
docker compose up -d                 # PG / Redis / NATS / Kafka / SeaweedFS
./reset.sh --keep                    # 建表 + 建 topic + 生成证书
go build -o bin/core ../cmd/core && go build -o bin/gateway ../cmd/gateway \
  && go build -o bin/authmock ../cmd/authmock && go build -o bin/media ../cmd/media \
  && go build -o bin/e2e .
./bin/authmock -config authmock.json &   # 认证服务
./bin/media    -config media.json    &   # 媒体(本基线用不到,但网关启动依赖配置)
./bin/core     -config core.json     &   # 内嵌 store + pusher + sequencer
./bin/gateway  -config gateway.json  &   # 网关(8080, TLS)
./bin/e2e -bench 1000                    # 单连接串行基线
```

多连接:

```bash
./bin/e2e -bench-conns 64 -bench-per-conn 100 -bench-inflight 16
```

- `-bench-conns N`:N 对会话(每对 = 1 发送连接 + 1 接收连接,不同 uid);
- `-bench-per-conn M`:每条发送连接发 M 条;
- `-bench-inflight K`:每条连接的在途未确认上限,`0` 表示纯流水线不限。

### 2026-12 单连接串行基线(环境快照)

环境:Apple Silicon mac、OrbStack 容器(PG 17 / Redis 7.4 / NATS / Kafka KRaft /
SeaweedFS)、core+gateway+authmock+media 四进程同机。

| 条数 | 总耗时 | 吞吐 | ack p50 | p90 | p99 | push p50 | p90 | p99 |
|---|---|---|---|---|---|---|---|---|
| 200 | 1.07s | 188 msg/s | 4.68ms | 6.16ms | 16.7ms | 4.81ms | 6.25ms | 16.7ms |
| 500 | 2.53s | 198 msg/s | 4.63ms | 5.87ms | 8.9ms | 4.74ms | 6.18ms | 9.1ms |
| 1000 | 5.03s | 199 msg/s | 4.52ms | 5.54ms | 10.1ms | 4.69ms | 5.73ms | 10.8ms |

观察:push 与 ack 几乎重合(差 ~0.2ms),pusher 消费 kafka-seq 的延迟被 ack 路径
(等 NATS 回复)掩盖;p99 抖动主要来自首次/偶发 GC 与容器冷启动,稳态 p99 在 10ms
内;单连接串行约 200 msg/s 的瓶颈是"等 ack → 等 push → 再发"的往返,不是服务端处理
能力。

### 多连接并发基线(环境快照)

| 会话对 | 消息数 | 吞吐 | ack p50 / p99 | push p50 / p99 |
|---|---|---|---|---|
| 1 | 100 | 190 msg/s | 80 / 106 ms | 80 / 106 ms |
| 4 | 400 | 648 msg/s | 89 / 129 ms | 90 / 129 ms |
| 16 | 1600 | 1802 msg/s | 127 / 210 ms | 172 / 269 ms |
| 32 | 3200 | 2342 msg/s | 151 / 222 ms | 485 / 850 ms |
| 48 | 4800 | 2849 msg/s | 189 / 307 ms | 570 / 997 ms |
| 64 | 6400 | 3330 msg/s | 190 / 416 ms | 863 / 1363 ms |

补充验证:64 对 × 200 条吞吐 3284 msg/s,饱和点在 ~3300 msg/s;64 对 + 在途窗口
64(不限流)吞吐 3347 msg/s 不变、ack p50 涨到 554ms——饱和后只增加排队。

观察:吞吐随连接数近似线性上升,64 对时触顶;ack 延迟增长平缓(80→190ms),
ingress/sequencer/store 写路径仍有富余;push 延迟从 80ms 恶化到 863ms,pusher 是
第一个饱和的组件(每条消息 × 每个 uid 一次 Registry 查询 + Push RPC)。

### pusher 水平扩实例(形态 B,环境快照)

方法:五进程 + N 个同消费组 `linkx-pusher` 实例,64 对 × 100 条,在途窗口 16;
网关、Redis、Kafka 单实例。

| pusher 实例 | 吞吐 | push p50 | ack p50 |
|---|---|---|---|
| 1 | 2656 msg/s | 974 ms | 222 ms |
| 2 | 3212 msg/s | 815 ms | 220 ms |
| 4 | 3749 msg/s | 396 ms | 228 ms |

单实例阶段耗时(`linkx_pusher_stage_seconds`,平均 1.58 条/批):recipients
0.0003ms、routes 0.264ms、push 0.298ms、total 0.566ms → 单实例上限 ≈2770 msg/s,
与实测 2656 吻合。

结论:扩实例有效(吞吐 +41%,push p50 −59%),但收益递减;2 实例只 +21%,4 实例
相对 2 实例再 +17%。原因是瓶颈转移到上游写路径——ack p50 稳定在 ~220ms,完全不随
pusher 实例数变化;当前形态 B 天花板 ≈3.75k msg/s,由 ack 路径
(gateway → ingress → sequencer)决定。

### Kafka producer linger 对比(环境快照)

方法:形态 B(单 pusher),64 对 × 100 条,窗口 16;每改一次配置重启对应进程,
预热一轮再测两轮。

| 组 | ingress linger | sequencer linger | 吞吐 | ack p50 | emit_ack |
|---|---|---|---|---|---|
| 基线 | 2ms | 2ms | 3.3–3.6k | ~210ms | 3.7–4.0ms |
| A | 0 | 2ms | 3.3–3.6k | ~205ms | 3.4–3.6ms |
| B | 5ms | 2ms | 3.1–3.7k | ~215ms | 3.5–4.5ms |
| C | 2ms | 0 | 3.0–3.4k | ~215ms | 3.1–3.5ms |
| D | 2ms | 5ms | 3.4–3.6k | ~225ms | 4.9–5.0ms |

结论:linger 对吞吐与端到端 ack 延迟没有显著影响(差异在 ±10% 噪声内);唯一单调
信号在 sequencer 的 emit_ack(0/2/5ms → 3.2/3.9/4.9ms)。默认保持 2ms;更在意单条
ack 可用 0;5ms 没有收益。写路径的进一步提升不在 linger,而在 broker 调优/扩容或
减少 produce 次数。

### 多 broker 验证(环境快照)

方法:3 节点 KRaft(单 controller),topic 64 分区、RF=3;其余同单 broker 基线。
本机 VM:8 CPU / 7.8GiB。

| 环境 | 吞吐 | ack p50 | ingress produce | sequencer emit_ack | push p50 |
|---|---|---|---|---|---|
| 单 broker(RF=1) | 3.3k msg/s | ~210 ms | 4.0 ms | 3.9 ms | ~730 ms |
| 3 broker(RF=3, acks=all) | 1.2–1.5k msg/s | 578–748 ms | 27 ms | 18 ms | 970–1600 ms |

结论:本机多 broker 显著变慢,成本来自 `acks=all` + RF=3 的副本确认;不能据此否定
生产多 broker(本机单 VM、共享资源、环回网络)。生产若用 RF=3,应调优
`replica.fetch.wait.max.ms` / `replica.fetch.max.bytes`,或按重要性分级 `acks`。

### pusher conv 级并行(环境快照)

改动:`processMessages` 从单 goroutine 串行 flush 每个 conv 改为"批内按 conv 归组、
组间并行、组内串行"(`BatchConcurrency` 默认 8);offset 仍是整批 barrier 后单点提交。

| 版本 | 吞吐 | ack p50 | push p50 | pusher lag |
|---|---|---|---|---|
| 串行(旧) | ~3.3k msg/s | ~210 ms | ~730 ms | 积压 |
| 并行(新) | 4.0–5.5k msg/s | 181–243 ms | 203–252 ms | 25(清空) |

结论:push 延迟大幅下降(730→203ms),吞吐提升 1.2–1.7×;瓶颈再次转移到写路径
(两次 Kafka produce 的 ack 成本)。群消息(同 conv 大量消息)退化为组内串行,
单会话大群扇出仍待单独压测。

### 长期结论

1. 串行单连接 ~200 msg/s 是延迟基线,不是容量上限;容量要用并发模式测。
2. 并发到 ~3.3k msg/s 后,pusher 先饱和;扩 pusher 或 conv 级并行能把推送延迟打下来。
3. 推送优化后,端到端吞吐由写路径(gateway → ingress → sequencer + 两次 produce)
   决定;linger 不是杠杆,broker 侧的 produce ack 才是。
4. 以上数字都绑定 2026-12 的本机环境;换机器、换部署形态、加副本后必须重测。

## 怎么验证

```bash
cd e2e && ./bin/e2e -bench 1000
./bin/e2e -bench-conns 64 -bench-per-conn 100 -bench-inflight 16
```

对拍指标:`ingress_stage_seconds`、`sequencer_stage_seconds`、
`linkx_pusher_stage_seconds`、`kafka_consumer_lag`,以及 e2e 输出的 ack/push
分位数。压测前确认没有残留进程(尤其多 pusher 实例)共享消费组,否则只推到部分分区。

## 相关

- 指标与观测:[`observability.md`](observability.md)
- 部署形态与配置:[`../../runbooks/deploy.md`](../../runbooks/deploy.md)
