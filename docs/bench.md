# 端到端压测基线(PF-01)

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

## 后续(PF-01 的剩余部分)

- 多连接并发压测(比如 50/200/1000 连接),找出吞吐拐点与最先饱和的组件;
- 群消息(1k / 10k 成员)的扇出成本单独测;
- 形态 B(5 进程)与形态 A 的同口径对比;
- 把结果纳入 CI 的「夜间基准」并设退化阈值(需要稳定的运行环境)。
