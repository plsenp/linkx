---
id: runtime-observability
title: 可观测性
type: reference
status: active
area: observability, platform
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: runbook-alerts, runbook-incident, architecture
---

# 可观测性

> TL;DR:日志、指标、链路追踪共用 `obs` 配置,统一在 `internal/obs.Setup` 装配;默认除
> 日志外全关。指标走 Prometheus pull,trace 走 OTLP/HTTP。告警阈值见告警手册。
> 适用:migrations `0001`–`0017`,所有服务进程 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 三类信号共用 `service` / `instance`;不配 `metrics.listen` 不开端口,不配
  `traces.endpoint` 不建 provider(span 是 no-op)。指标端口由 `Setup` 预绑定,
  地址非法/端口占用在启动期失败。
- 告警阈值与接警处置不在这里,见 [告警手册](../../runbooks/alerts.md)。
- 异步链路(raw / kafka-seq)的 traceparent 已注入和提取,但消费端 span 尚未落地,
  sequencer 之后目前是独立 trace 起点。

## 细节

### 配置

每个进程的 JSON 配置里都有一个 `obs` 块;老配置只写 `log_level` 时继续生效:

```json
"obs": {
  "service": "linkx-core", "instance": "core-1",
  "logs":    {"level": "info", "format": "json"},
  "metrics": {"listen": "127.0.0.1:59701"},
  "traces":  {"enabled": true, "endpoint": "http://127.0.0.1:4318",
              "sample_ratio": 0.1, "timeout": "3s", "headers": {"Authorization": "Bearer xxx"}}
}
```

| 字段 | 默认 | 说明 |
|---|---|---|
| `service` | 进程名(`linkx-core`) | 写入 trace 的 `service.name`,指标/日志按它下钻 |
| `instance` | 空(有 `instance_id` 时沿用) | `service.instance.id`,多实例排障用 |
| `logs.level` | 空时沿用 `log_level`,否则 `info` | debug/info/warn/error |
| `logs.format` | `text` | `json` 给采集端 |
| `metrics.listen` | 空 = 不开 | 建议只绑内网/本机,`/metrics` 不暴露公网 |
| `traces.enabled` | `false` | 显式开关,空 endpoint 时也不会开 |
| `traces.endpoint` | — | OTLP/HTTP base URL,POST 到 `<endpoint>/v1/traces` |
| `traces.sample_ratio` | `0.1` | 头部采样;父级已采样时跟随父级 |
| `traces.timeout` | `3s` | 单次导出上限 |

端口不冲突是部署侧的事:e2e 每个进程一个端口(`59701`–`59708`),生产按实例分配;完整端口表见 [部署形态与端口](deployment.md)。

### 指标

**进程级(自动注册)**:`go_*`(goroutine、GC、内存)、`process_*`(CPU、RSS、fd)。

**gRPC 传输层(拦截器自动埋点)**:

| 指标 | 标签 | 用途 |
|---|---|---|
| `linkx_grpc_server_started_total` | `service, method` | QPS |
| `linkx_grpc_server_handled_total` | `service, method, code` | 成功率 / 错误码分布 |
| `linkx_grpc_server_handling_seconds` | `service, method` | P50/P99 延迟 |
| `linkx_grpc_server_inflight_requests` | `service` | 在途请求,判断排队 |
| `linkx_grpc_client_started_total` / `_handled_total` / `_handling_seconds` | `service, method[, code]` | 下游依赖健康度 |

`code` 是 gRPC 状态码字符串(`OK` / `InvalidArgument` / `Unavailable`…)。
**Canceled 不打 Warn 日志**(客户端翻页取消是正常行为),但会记指标。

**业务指标**(通过已有 `Stats()` 原子计数回调暴露,不在写路径加埋点):

| 进程 | 指标 |
|---|---|
| core / sequencer | `linkx_sequencer_processed_total`、`_duplicates_total`、`_invalid_total`、`_snapshots_total`、`_snapshot_failures_total`、`_event_dedup_errors_total`;gauge:`_dedup_entries`、`_inflight`、`_pending_entries`;counter:`_backpressure_total` |
| core / store | `linkx_store_stored_total`、`linkx_store_duplicates_total`、`linkx_store_invalid_total`、`linkx_store_insert_permanent_errors_total`(永久错误跳过并计入死信,>0 = 数据缺失) |
| core / pusher | `linkx_pusher_messages_total`、`_delivered_total`、`_failed_total`、`_offline_total`、`_no_route_total`、`_dead_total`、`_push_budget_exhausted_total`、`_offline_events_total`(按收件人计) |
| gateway | `linkx_gateway_authed_total`、`_sent_total`、`_failed_total`、`_authed_connections`、`_authed_rejected_total`、`_idle_closed_total`、`_push_slow_failed_total` |
| gateway / media | `linkx_auth_client_{hits,misses,stale,upstream_failures,rejected,negative_hits}_total`、`linkx_auth_client_breaker_open` |
| core / ingress | `linkx_ingress_seq_reply_timeouts_total`、`linkx_ingress_nats_connected` |
| core / ingress(outbox relay) | `linkx_outbox_pending`、`linkx_outbox_attempts`、`linkx_outbox_failed_total`、`linkx_outbox_dead_total` |
| 所有消费进程 | `linkx_kafka_consumer_lag`(分区级,标签 group/topic/partition)、`linkx_kafka_consumer_lag_group`(汇总,告警用) |

**阶段耗时直方图**(按模块注册,均带 `stage` 标签):

| 指标 | stage |
|---|---|
| `linkx_gateway_stage_seconds` | `send` / `revoke` / `total` |
| `linkx_ingress_stage_seconds` | `produce` / `reply` / `send` / `total` |
| `linkx_sequencer_stage_seconds` | `prefetch` / `process` / `snapshot` / `raw_age` / `emit_ack` / `reply` / `total` |
| `linkx_store_stage_seconds` | `insert` |
| `linkx_pusher_stage_seconds` | `recipients` / `routes` / `push` / `total` |

HistogramVec 是懒注册的:没有流量时 `/metrics` 里不会出现该指标行,排查前先跑一轮流量。

**消费 lag** 由 `wire.StartKafkaLagReporter` 后台每 15s 刷新(kadm 查组提交位点与
分区末端 offset);core 上报 store/pusher/sequencer 三组,独立进程各上报自己的组。
**outbox 积压**来自 relay 每轮扫描前的 `count(*)`:pending 是量,attempts 是重试压力
(积压不大但 attempts 持续涨 = 同一批记录反复失败)。`outbox_dead_total > 0` 表示重试
超限、事件永久丢失,必须告警并人工补投。

> sequencer 指标来自 `kafkarun.Runner.Stats()`:它是**当前归属分区**的瞬时视图
> (分区迁移后新 owner 从自己的检查点继续),不是进程生命周期累计。

**还没埋的**:端到端推送延迟分布(需要客户端回执采样);NATS 丢回复已有
`linkx_ingress_seq_reply_timeouts_total` 与 `linkx_ingress_nats_connected`。抓取按
进程端口配 `static_configs` / `file_sd` 即可。

### 链路追踪

已串起来的链路:

```
客户端 ──WS──> gateway ──gRPC──> ingress/core ──gRPC──> auth / history / conv / read
                  │                    │
                  └──gRPC──> 其他 core 入口
```

- gRPC 服务端拦截器从 `metadata` 提取 W3C `traceparent`,开 **server span**;
- gRPC 客户端拦截器开 **client span** 后把 `traceparent` 注入 metadata;
- 同一进程内 `context` 传递;日志通过 ctx 自动带 `trace_id` / `span_id`;
- 未配置 trace 时全部是 no-op,不建 provider。

采样为 `ParentBased(TraceIDRatioBased(sample_ratio))`:入口按比例采样,子 span 跟随
父级,一条 trace 要么全有要么全无。生产从 `0.01`–`0.1` 起步,排查期临时调 1。导出为
OTLP/HTTP JSON(POST `<endpoint>/v1/traces`),`BatchSpanProcessor` 批处理,退出时 flush。

**异步链路边界**:`obs.Traceparent(ctx)` / `obs.WithTraceparent(ctx, hdr)` /
`obs.StartConsumerSpan` 已提供,raw / kafka-seq 的 traceparent 注入与提取也已接线
(ingress 写 raw、sequencer 转发、store/pusher 提取)。尚未落地的是消费端 span:
`StartConsumerSpan` 还没有生产调用,sequencer → store/pusher 段目前是独立 trace 起点,
排「消息为什么慢」仍要看各进程 RPC 指标与阶段直方图。

### 日志

业务代码用 `log := obs.From(ctx)` 取带 `trace_id` / `span_id` 的 logger,也支持
`log.InfoContext(ctx, …)`;两种路径不会重复注入字段。

gRPC 拦截器在**失败**时自动打一条 `grpc failed` 日志,带
`method/code/duration_ms/trace_id`,这是「按 trace_id 找到一次失败请求」最常用的一步;
成功请求不逐条打日志(量太大,指标已经覆盖)。

### 关停与资源

`Runtime.Shutdown()`(每个 cmd 都 `defer`)先关指标 HTTP,再 flush 并关 tracer
provider,预算 5s;`kill -9` 最多丢最后一批 span(默认 5s 一批),与日志丢失语义一致。

### 排障速查

| 现象 | 先看 |
|---|---|
| `/metrics` 连接被拒 | 该进程的 `obs.metrics.listen` 没配(不配就不开端口);配了启动日志会打 `metrics listening` |
| `/metrics` 404 | 端口已开但路径不对(抓取地址少了/多了前缀) |
| trace 断在 gateway | 下游是否配置了 trace(没配时客户端仍注入,但 traceparent 被忽略且不报错) |
| trace 只有一半 span | 采样:入口比例决定整条 trace;把 `sample_ratio` 调到 1 复现 |
| Collector 没收到 | `traces.enabled` 是否为 true、endpoint 是否为 base URL、进程日志里的 traces Warn |
| 日志没有 trace_id | 该行是否用 `obs.From(ctx)` / `InfoContext`;没有 ctx 的启动日志本来就没有 |

## 验证

```bash
curl -s http://127.0.0.1:59701/metrics | head       # 指标端口
curl -s http://127.0.0.1:59701/healthz              # 健康检查
go test ./internal/obs/...                          # traceparent 往返与 exporter 单测
```

启动日志出现 `metrics listening` 才说明端口真的开了;`/metrics` 无对应指标行时先跑
一轮流量(HistogramVec 懒注册)。trace 把 `sample_ratio` 调到 1,确认一条请求的
gateway → ingress → history 在同一个 trace 下。

## 相关

- [告警手册](../../runbooks/alerts.md)
- [排障手册](../../runbooks/incident.md)
- [系统架构](../../overview/architecture.md)
- [部署形态与端口](deployment.md)
