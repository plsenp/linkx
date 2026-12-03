# 端到端压测基线(PF-01)

> 状态:**当前压测基线(2026-12)**。数字是具体环境快照,会随机器/部署变化;
> 方法、口径与瓶颈结论是长期结论。

这份文档记录**最小可复现**的端到端基线:单连接串行发送、单聊、两个客户端
(发送端 + 接收端)。它测的是「一条消息从网关进来、定序、落库、再推回另一个
连接」的完整路径延迟与单连接吞吐。

## 口径(先看这里再看数字)

- **单聊 `p:1001:1002`**:不经过群成员查询,排除 `conv_member` 的影响。
  群消息的额外成本(成员/在线查询 + 扇出)要另测。
- **串行发送**:一条 `SendAck` 回来再发下一条。得到的是**单连接串行的下限**,
  不是系统吞吐上限 —— 上限取决于并发连接数、Kafka 分区数、PG 与 pusher
  的并行度。把这里的数字当成「单用户视角的延迟基线」。
- **send ack 延迟** = 发送 → 收到 `SendAck`(produce raw + 定序 + NATS 回复)。
- **push 延迟** = 发送 → 接收端收到 `Push`(pusher 消费 kafka-seq + 扇出)。
- 预热一条不计入:排除连接建立与缓存冷启动。

## 复现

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
./bin/e2e -bench 1000                    # 压测基线
```

## 2026-12 基线(本机 OrbStack,形态 A)

环境:Apple Silicon mac、OrbStack 容器(PG 17 / Redis 7.4 / NATS / Kafka KRaft /
SeaweedFS)、core+gateway+authmock+media 四进程同机。

| 条数 | 总耗时 | 吞吐 | send ack p50 | p90 | p99 | push p50 | p90 | p99 |
|---|---|---|---|---|---|---|---|---|
| 200 | 1.07s | 188 msg/s | 4.68ms | 6.16ms | 16.7ms | 4.81ms | 6.25ms | 16.7ms |
| 500 | 2.53s | 198 msg/s | 4.63ms | 5.87ms | 8.9ms | 4.74ms | 6.18ms | 9.1ms |
| 1000 | 5.03s | 199 msg/s | 4.52ms | 5.54ms | 10.1ms | 4.69ms | 5.73ms | 10.8ms |

观察:

- **push 与 send ack 几乎重合**(差 ~0.2ms):pusher 消费 kafka-seq 的延迟被
  ack 路径(等 NATS 回复)掩盖了 —— 推送在 ack 回来之前就已经发出去了。
- **p99 抖动主要来自首次/偶发 GC 与容器冷启动**(max 65–70ms 出现在 1000 条
  那次,复测 500 条时 max 只有 15ms)。稳态 p99 在 10ms 内。
- 单连接串行吞吐约 200 msg/s:瓶颈是「等 ack → 等 push → 再发下一条」的
  往返,不是服务端处理能力。多连接并发时该数字应随连接数上升,直到
  Kafka 分区或 PG 成为瓶颈 —— 那是下一轮压测工具要回答的问题。

## 多连接并发基线(2026-12,同环境)

命令:

```bash
./bin/e2e -bench-conns 64 -bench-per-conn 100 -bench-inflight 16
```

- `-bench-conns N`:N 对会话(每对 = 1 发送连接 + 1 接收连接,不同 uid);
  发送端**流水线**发送(不等 ack),ack/push 在接收侧匹配发送时刻算延迟。
- `-bench-per-conn M`:每条发送连接发 M 条。
- `-bench-inflight K`:每条连接的在途未确认上限(模拟真实客户端的窗口),
  `0` 表示纯流水线不限。

| 会话对 | 消息数 | 吞吐 | ack p50 / p99 | push p50 / p99 |
|---|---|---|---|---|
| 1 | 100 | 190 msg/s | 80 / 106 ms | 80 / 106 ms |
| 4 | 400 | 648 msg/s | 89 / 129 ms | 90 / 129 ms |
| 16 | 1600 | 1802 msg/s | 127 / 210 ms | 172 / 269 ms |
| 32 | 3200 | 2342 msg/s | 151 / 222 ms | 485 / 850 ms |
| 48 | 4800 | 2849 msg/s | 189 / 307 ms | 570 / 997 ms |
| 64 | 6400 | 3330 msg/s | 190 / 416 ms | 863 / 1363 ms |

补充验证:

- 64 对 × 200 条:吞吐 **3284 msg/s**(与 ×100 几乎相同)→ 饱和点在
  **~3300 msg/s** 附近,加大负载只增加排队不增加吞吐。
- 64 对 + 在途窗口 64(不限流):吞吐 3347 msg/s 不变,ack p50 涨到 554ms
  —— 同样是「饱和后排队」的特征。

观察:

- **吞吐随连接数近似线性上升**,在 64 对(128 连接)时触顶 ~3.3k msg/s。
- **ack 延迟增长平缓**(80→190ms):ingress/sequencer/store 这条写路径
  在 3.3k msg/s 下仍有富余。
- **push 延迟随并发急剧恶化**(80ms→863ms,与 ack 的差距从 0 扩到 673ms):
  **pusher 是第一个饱和的组件**。它的扇出是「每条消息 × 每个 uid 一次
  Registry 查询 + Push RPC」,并发上来后队列先堆起来。要提升整体吞吐,
  下一步应该优化 pusher(批量化/并发度)或水平扩 pusher 实例。
- 单连接串行的 p50 只有 ~5ms,而并发模式在途 16 时 p50 已 80ms —— 差额是
  **在途窗口的排队**:100 条消息、窗口 16,平均有 ~16 条在排队,单条处理
  5ms 就解释了大部分延迟。这是排队论意义上的正常值,不是服务端变慢。

## 水平扩 pusher 实例验证(2026-12)

**方法**:形态 B(ingress/sequencer/store/pusher/gateway 五进程)+ 起 N 个同消费组
`linkx-pusher` 的 pusher 实例(每实例独立 metrics 端口,配置见
`e2e/pusher2.json` / `pusher3.json` / `pusher4.json`);网关、Redis、Kafka 均为
单实例。64 对会话 × 每连接 100 条,在途窗口 16。

| pusher 实例 | 吞吐 | push p50 | ack p50 |
|---|---|---|---|
| 1 | 2656 msg/s | 974 ms | 222 ms |
| 2 | 3212 msg/s | 815 ms | 220 ms |
| 4 | 3749 msg/s | 396 ms | 228 ms |

**单实例阶段耗时**(`linkx_pusher_stage_seconds`,按批;平均 1.58 条/批):

| 阶段 | 每批耗时 | 说明 |
|---|---|---|
| recipients | 0.0003 ms | 单聊零查询(群聊才查成员缓存/DB) |
| routes | 0.264 ms | Redis 批量查在线(单次往返) |
| push | 0.298 ms | 网关 Push RPC(单次往返,同步等) |
| total | 0.566 ms | → 单实例上限 ≈ 2770 msg/s,与实测 2656 吻合 |

**结论**:

1. **扩实例确实有效**:吞吐 +41%,push p50 −59%(974→396ms)。
2. **但收益递减**,且拐点很清楚:2 实例只 +21%,4 实例相对 2 实例再 +17%。
   原因是**瓶颈在 2–4 实例之间转移到了上游写路径**——ack p50 稳定在
   ~220ms,完全不随 pusher 实例数变化;端到端总耗时的决定项从「推送完成」
   变成了「生产(ack)完成」。
3. 当前形态 B 的天花板 ≈ **3.75k msg/s**,由 ack 路径
   (gateway → ingress → sequencer)决定,不是 pusher。
4. 单实例 0.57ms 里 99% 是两次网络往返(Redis + 网关 RPC),CPU 基本空闲:
   **扩实例是当前最经济的提升手段**;单实例内的进一步优化应聚焦减少往返
   (本地在线状态缓存 / Push RPC 合并)或流水线化(conv 级并行)。

**后续(已完成,见后文)**:conv 级并行已落地;ack 路径的瓶颈也已分析到
produce ack 成本(见「Kafka producer linger」与「多 broker」两节)。

## Kafka producer linger 对比实验(2026-12)

**方法**:形态 B(单 pusher),64 对 × 100 条,在途窗口 16。`producer_linger_ms`
同时作用于 ingress 写 raw 与 sequencer 写 kafka-seq 两条 produce 路径;每改一次
配置重启对应进程,**先跑一轮预热(不计入)再测 2 轮**,打乱组顺序抵消冷启动/
顺序效应。指标取 `ingress_stage_seconds{stage="produce"}` 与
`sequencer_stage_seconds{stage="emit_ack"}` 的均值。

| 组 | ingress linger | sequencer linger | 吞吐 | ack p50 | produce | emit_ack |
|---|---|---|---|---|---|---|
| 基线 | 2ms | 2ms | 3.3–3.6k | ~210ms | 4.0–4.2ms | 3.7–4.0ms |
| A | 0 | 2ms | 3.3–3.6k | ~205ms | 3.4–3.7ms | 3.4–3.6ms |
| B | 5ms | 2ms | 3.1–3.7k | ~215ms | 3.5–5.1ms | 3.5–4.5ms |
| C | 2ms | 0 | 3.0–3.4k | ~215ms | 3.8–4.6ms | **3.1–3.5ms** |
| D | 2ms | 5ms | 3.4–3.6k | ~225ms | 3.6–4.2ms | **4.9–5.0ms** |

**结论**:

1. **linger 对吞吐与端到端 ack 延迟没有显著影响**(差异都在 ±10% 的环境噪声内,
   本机单 broker + 本地环回,批量收益与等待成本互相抵消)。
2. **唯一的单调信号**在 sequencer 的 emit_ack:linger 0 / 2 / 5ms 对应
   3.2 / 3.9 / 4.9ms —— linger 直接加在 produce ack 上,符合预期。
3. ingress produce 的 linger 效应更弱(3.4–4.2ms,差 <1ms):2ms 及以上的合并
   把 broker 请求数降下来,抵掉了等待成本。
4. **参数建议**:默认保持 2ms;若更在意单条 ack 延迟,sequencer 可用 0
   (少 ~0.7ms,代价是 broker 请求数上升,多实例时需要权衡);**5ms 没有收益**。
5. **写路径的进一步提升不在 linger 上**:瓶颈是 Kafka broker 侧的 produce
   ack(~3–5ms 的固定成本,两次 produce 叠加),方向应是 broker 调优/扩容
   或减少 produce 次数,而非生产者参数微调。

## 多 broker 验证(2026-12)

**方法**:用 `e2e/kafka-cluster.yml` 起 3 节点 KRaft 集群(单 controller),
topic 64 分区、`replication-factor=3`;其余与单 broker 基线相同(形态 B,
单 pusher,64 对 × 100,在途窗口 16)。本机 VM:8 CPU / 7.8GiB。

> 首次测量被污染:上次多实例实验残留的第二个 pusher 进程还在跑,同组两
> 实例各分一半分区,推送只到 3500/6400。清掉残留进程后重测,以下数据是
> 干净环境的。

| 环境 | 吞吐 | ack p50 | ingress produce | sequencer emit_ack | push p50 |
|---|---|---|---|---|---|
| 单 broker(RF=1) | 3.3k msg/s | ~210 ms | 4.0 ms | 3.9 ms | ~730 ms |
| 3 broker(RF=3, acks=all) | 1.2–1.5k msg/s | 578–748 ms | **27 ms** | **18 ms** | 970–1600 ms |

**结论**:

1. **本机环境下多 broker 显著变慢**:produce 4→27ms、emit_ack 3.9→18ms,
   吞吐降到 1/2~1/3。变慢发生在写路径的副本确认上,不是 CPU(3 个 broker
   CPU 占用只有 1–3%)。
2. 成本来源:**`acks=all` + `replication-factor=3` 的副本确认**——leader
   要等 ISR 里两个 follower 的 fetch 确认,follower 的拉取节奏
   (`replica.fetch.*`)构成了 ack 延迟的下限;叠加 3 个 JVM 在 7.8GiB VM
   里的内存竞争(3×~1GB)。
3. **不能据此否定多 broker**:本机是单 VM、共享资源、环回网络,与生产
   跨机部署的权衡完全不同。但数据说明:**写路径对副本确认成本非常敏感**。
   生产若用 RF=3,应调优 `replica.fetch.wait.max.ms`/`replica.fetch.max.bytes`,
   或按消息重要性分级用 `acks`,或用 `min.insync.replicas=2` 平衡持久性
   与延迟。
4. 后续:资源独立的 broker 上复测、`acks=1` 对比、2 broker + RF=2 的
   折中方案。

## pusher conv 级并行(2026-12)

**改动**:`processMessages` 从「单 goroutine 串行 flush 每个 conv」改为
「批内按 conv 归组、组间并行、组内串行」(`BatchConcurrency` 默认 8);
offset 提交仍是整批 barrier 之后的单点提交(Kafka offset 是分区级位置,
不能按 conv 跳)。

**实测**(单 broker,形态 B,64 对 × 100,在途窗口 16,预热 1 轮 + 2 轮):

| 版本 | 吞吐 | ack p50 | push p50 | pusher lag |
|---|---|---|---|---|
| 串行(旧) | ~3.3k msg/s | ~210 ms | ~730 ms | 积压 |
| 并行(新) | **4.0–5.5k msg/s** | 181–243 ms | **203–252 ms** | 25(清空) |

**结果**:

1. **push 延迟大幅下降**(730→203ms):pusher 不再积压,推送与 ack 的延迟
   差距从 ~500ms 收敛到 ~20ms。
2. **吞吐提升 1.2–1.7×**,但低于理论 4–8× —— 瓶颈已经转移到**写路径**
   (两次 Kafka produce 的 ack 成本,见前文):pusher 不再是流水线的短板,
   端到端吞吐现在由 ingress/sequencer 决定。
3. pusher 单批处理耗时 1.23ms(负载更高时略升),但并行让它在单位墙钟
   时间处理更多批;`kafka_consumer_lag` 从积压降到 25,满足「不再滞后」。
4. 群消息(同 conv 大量消息)会退化为组内串行——这条路径本来就必须有序,
   并行收益预期集中在多会话热负载。单会话大群的扇出成本仍待单独压测。

**结论**:conv 级并行是有效的单实例优化(推送延迟 -70%、吞吐 +20~70%),
但要让端到端吞吐继续上行,需要同时解决写路径的 Kafka produce 成本
(前面 linger/多 broker 实验已证明这部分是固定成本,属于部署/调优范畴)。

## 后续

- 群消息(1k / 10k 成员)的扇出成本单独测;
- 形态 B(5 进程)与形态 A 的同口径对比;
- ~~pusher 优化后复测饱和点~~ → 已完成,见上一节(4.0–5.5k msg/s,
  瓶颈转移到写路径);
- 把结果纳入 CI 的「夜间基准」并设退化阈值(需要稳定运行环境)。
