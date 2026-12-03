# 可观测性:日志、指标、链路追踪

> 状态:已实施。代码在 `internal/obs`,进程装配在各 `cmd/*/main.go` 与
> `internal/wire`。适用版本:`migrations/0001`–`0017`。

三件事共用一份配置(服务名 / 实例 / 采样率),统一在 `internal/obs.Setup` 装配:

| 关注点 | 实现 | 出口 |
|---|---|---|
| 日志 | `log/slog`(text / json),handler 从 ctx 注入 trace_id/span_id | stderr,由部署侧采集 |
| 指标 | Prometheus client,独立 registry + 每个进程一个 HTTP 端口 | `GET /metrics`(Prometheus 抓取) |
| 链路追踪 | OpenTelemetry SDK(W3C traceparent),OTLP/HTTP JSON 导出 | `<endpoint>/v1/traces`(Collector) |

**默认全关**:不配 `metrics.listen` 不开端口,不配 `traces.endpoint` 不建
provider(span 是 no-op)。日志始终可用,`obs.logs.level/format` 可调。

---

## 1. 配置

每个进程的 JSON 配置里都有一个 `obs` 块(与 `log_level` 兼容:老配置只写
`log_level` 时继续生效):

```json
"obs": {
  "service": "linkx-core",
  "instance": "core-1",
  "logs":    {"level": "info", "format": "json"},
  "metrics": {"listen": "127.0.0.1:59701"},
  "traces":  {"enabled": true, "endpoint": "http://127.0.0.1:4318",
              "sample_ratio": 0.1, "timeout": "3s",
              "headers": {"Authorization": "Bearer xxx"}}
}
```

| 字段 | 默认 | 说明 |
|---|---|---|
| `service` | 进程名(`linkx-core`) | 写入 trace 的 `service.name`,指标/日志按它下钻 |
| `instance` | 空(有 `instance_id` 时沿用) | `service.instance.id`,多实例排障用 |
| `logs.level` | 空时沿用 `log_level`,否则 `info` | debug/info/warn/error |
| `logs.format` | `text` | `json` 给采集端 |
| `metrics.listen` | 空 = 不开 | 建议只绑内网/本机,`/metrics` 不该暴露公网 |
| `traces.enabled` | `false` | 显式开关,空 endpoint 时也不会开 |
| `traces.endpoint` | — | OTLP/HTTP base URL,POST 到 `<endpoint>/v1/traces` |
| `traces.sample_ratio` | `0.1` | 头部采样;父级已采样时跟随父级 |
| `traces.timeout` | `3s` | 单次导出上限 |

**端口不冲突是部署侧的事**:e2e 里每个进程一个端口(`59701`–`59708`),
生产按实例/进程分配,Prometheus 的 `file_sd`/K8s annotation 都可以。

---

## 2. 指标

### 2.1 进程级(自动注册)

- `go_*`(goroutine、GC、内存等,`collectors.NewGoCollector`);
- `process_*`(CPU、RSS、fd,`collectors.NewProcessCollector`)。

### 2.2 gRPC 传输层(拦截器自动埋点)

| 指标 | 标签 | 用途 |
|---|---|---|
| `linkx_grpc_server_started_total` | `service, method` | QPS |
| `linkx_grpc_server_handled_total` | `service, method, code` | 成功率 / 错误码分布 |
| `linkx_grpc_server_handling_seconds` | `service, method` | P50/P99 延迟 |
| `linkx_grpc_server_inflight_requests` | `service` | 在途请求,判断排队 |
| `linkx_grpc_client_started_total` / `_handled_total` / `_handling_seconds` | `service, method[, code]` | 下游依赖健康度 |

`code` 是 gRPC 状态码字符串(`OK`/`InvalidArgument`/`Unavailable`…)。
**Canceled 不会打 Warn 日志**(客户端翻页取消是正常行为),但会记指标。

### 2.3 业务指标(各进程按需注册)

用已有 `Stats()` 原子计数回调暴露(`CounterFunc`),不在写路径上加埋点:

| 进程 | 指标 |
|---|---|
| core / sequencer | `linkx_sequencer_processed_total`、`_duplicates_total`、`_invalid_total`、`_snapshots_total`、`_snapshot_failures_total`、`_event_dedup_errors_total`;gauge:`_dedup_entries`、`_inflight`、`_pending_entries`;counter:`_backpressure_total` |
| core / store | `linkx_store_stored_total`、`linkx_store_duplicates_total`、`linkx_store_invalid_total`、`linkx_store_insert_permanent_errors_total`(永久错误跳过并计入死信,>0 = 数据缺失) |
| core / pusher | `linkx_pusher_messages_total`、`_delivered_total`、`_failed_total`、`_offline_total`、`_no_route_total`、`_dead_total`、`_push_budget_exhausted_total`、`_offline_events_total`(离线触达事件尝试数,按收件人计) |
| gateway | `linkx_gateway_authed_total`、`_sent_total`、`_failed_total`、`_authed_connections`、`_authed_rejected_total`、`_idle_closed_total`、`_push_slow_failed_total` |
| gateway / media | `linkx_auth_client_{hits,misses,stale,upstream_failures,rejected,negative_hits}_total`、`linkx_auth_client_breaker_open`(认证缓存/熔断) |
| core / ingress | `linkx_ingress_seq_reply_timeouts_total`、`linkx_ingress_nats_connected` |
| core / ingress | `linkx_outbox_pending`、`linkx_outbox_attempts`、`linkx_outbox_failed_total`、`linkx_outbox_dead_total`(outbox relay) |
| 所有消费进程 | `linkx_kafka_consumer_lag`(分区级,标签 group/topic/partition)、`linkx_kafka_consumer_lag_group`(汇总,告警用) |

**阶段耗时直方图**(2026-12 新增)按模块注册,均带 `stage` 标签:

| 指标 | stage |
|---|---|
| `linkx_gateway_stage_seconds` | `send` / `revoke` / `total` |
| `linkx_ingress_stage_seconds` | `produce` / `reply` / `send` / `total` |
| `linkx_sequencer_stage_seconds` | `prefetch` / `process` / `snapshot` / `raw_age` / `emit_ack` / `reply` / `total` |
| `linkx_store_stage_seconds` | `insert` |
| `linkx_pusher_stage_seconds` | `recipients` / `routes` / `push` / `total` |

HistogramVec 是懒注册的:没有流量时 `/metrics` 里不会出现该指标行,排查前
先跑一轮流量。

**消费 lag** 由 `wire.StartKafkaLagReporter` 后台每 15s 刷新(kadm 查组提交
位点与分区末端 offset),core 上报 store/pusher/sequencer 三组,独立进程各上报
自己的组。**outbox 积压**来自 relay 每轮扫描前的 `count(*)`:pending 是量,
attempts 是重试压力(积压不大但 attempts 持续涨 = 同一批记录反复失败,和
「单纯消费滞后」是两种问题)。`outbox_dead_total > 0` 表示重试超限、事件永久
丢失,必须告警并人工补投。

**还没埋的**(见 §7):端到端推送延迟分布(需要客户端回执采样);NATS 丢回复
已有 `linkx_ingress_seq_reply_timeouts_total` 与 `linkx_ingress_nats_connected`。

> sequencer 指标来自 `kafkarun.Runner.Stats()`:它是**当前归属分区**的瞬时
> 视图(分区迁移后新 owner 从自己的检查点继续),不是进程生命周期累计。

### 2.4 抓取示例

```yaml
# prometheus.yml
scrape_configs:
  - job_name: linkx
    static_configs:
      - targets: ["10.0.0.5:59701"]   # core
      - targets: ["10.0.0.5:59702"]   # gateway
```

---

## 3. 链路追踪

### 3.1 已经串起来的链路

```
客户端 ──WS──> gateway ──gRPC──> ingress/core ──gRPC──> auth / history / conv / read
                  │                    │
                  └──gRPC──> 其他 core 入口
```

- gRPC 服务端拦截器:从 `metadata` 提取 W3C `traceparent`,开 **server span**;
- gRPC 客户端拦截器:开 **client span** 后把 `traceparent` 注入 metadata;
- 同一进程内 `context` 传递;日志通过 ctx 自动带 `trace_id`/`span_id`;
- 未配置 trace 时全部是 no-op,零分配级的开销(不建 provider)。

### 3.2 采样

`ParentBased(TraceIDRatioBased(sample_ratio))`:入口按比例采样,子 span 跟随
父级决定 —— 一条 trace 要么全有要么全无,不会出现「一半 span」。生产从
`0.01`–`0.1` 起步,排查期临时调 1。

### 3.3 导出

OTLP/HTTP JSON(POST `<endpoint>/v1/traces`),batch 由 SDK 的
`BatchSpanProcessor` 负责,进程退出时 `Runtime.Close` 会 flush。

> 为什么手写 exporter:官方 `otlptracehttp` 的可用版本与 otel sdk 1.46
> 不匹配,而 OTLP/HTTP JSON 是稳定协议(见 `internal/obs/otlpjson.go`)。
> 换官方 exporter 只需替换 `SpanExporter` 实现,不影响拦截器与埋点。

Collector 侧无需特别配置(标准 OTLP/HTTP receiver 即可),`sample_ratio`
已在客户端生效。

### 3.4 异步链路(trace 传播的边界)

`internal/obs` 已提供跨队列的传播原语,并用单测钉住了往返:

```go
// 生产端:把当前 span 的 W3C traceparent 写进消息头
hdr := obs.Traceparent(ctx)              // "" 表示当前无有效 span

// 消费端:还原父上下文,再开 consumer span
ctx = obs.WithTraceparent(ctx, hdr)
ctx, span := obs.StartConsumerSpan(ctx, "store.consume",
    attribute.String("conv", m.Conv), attribute.Int64("seq", m.Seq))
defer span.End()
```

**当前状态**:gRPC 链路已全量接入;raw / kafka-seq 的 traceparent 注入与
提取也已接线(ingress 写 raw、sequencer 转发、store/pusher 提取)。尚未落地
的是**消费端 span**(`obs.StartConsumerSpan` 还没有生产调用),所以
sequencer → store/pusher 段目前是独立的 trace 起点 —— 排「消息为什么慢」时
仍要看各进程的 RPC 指标与阶段直方图。

---

## 4. 日志与 trace 关联

业务代码推荐:

```go
log := obs.From(ctx)          // 进程 logger + 当前 span 的 trace_id/span_id
log.Info("deliver failed", "row", id, "err", err)
```

也支持 `log.InfoContext(ctx, …)`:handler 会从 ctx 补齐字段。两种路径不会
重复注入(重复字段会让采集端出现两个 `trace_id`)。

gRPC 拦截器在**失败**时自动打一条 `grpc failed` 日志,带
`method/code/duration_ms/trace_id`,这是「按 trace_id 找到一次失败请求」
最常用的一步;成功请求不逐条打日志(量太大,指标已经覆盖)。

---

## 5. 关停与资源

- `Runtime.Shutdown()`(每个 cmd 都 `defer`)先关指标 HTTP,再 flush 并关
  tracer provider,预算 5s;
- 指标端口由 `Setup` **预绑定**:地址非法/端口占用在启动期就失败,不会
  出现「进程起来了但 /metrics 404」;
- span 批处理在关停时 flush;进程被 `kill -9` 时最多丢最后一批(默认
  5s 一批,由 SDK 决定),这与日志丢失的语义一致。

---

## 6. 故障排查

| 现象 | 先看 |
|---|---|
| `/metrics` 连接被拒 | 该进程的 `obs.metrics.listen` 没配(不配就不开端口);配了会在启动日志里打 `metrics listening` |
| `/metrics` 404 | 端口已开但路径不对(抓取地址少了/多了前缀) |
| trace 断在 gateway | 下游是否配置了 trace(没配时客户端仍会注入,traceparent 被忽略但不会报错) |
| trace 只有一半 span | 采样:入口的比例采样决定整条 trace;把 `sample_ratio` 调到 1 复现 |
| Collector 没收到 | `traces.enabled` 是否为 true、endpoint 是否为 base URL、导出错误在进程日志 `traces` 相关 Warn |
| 日志没有 trace_id | 该行是否用 `obs.From(ctx)` / `InfoContext`;没有 ctx 的启动日志本来就没有 |

---

### 2.5 告警规则(起步版)

```yaml
groups:
  - name: linkx
    rules:
      - alert: KafkaConsumerLagHigh
        expr: linkx_kafka_consumer_lag_group > 50000
        for: 10m
        labels: { severity: warning }
        annotations: { summary: "{{ $labels.group }} 消费滞后 {{ $value }} 条" }
      - alert: OutboxBacklog
        expr: linkx_outbox_pending > 10000
        for: 10m
        labels: { severity: warning }
      - alert: OutboxDeadLetter
        expr: increase(linkx_outbox_dead_total[5m]) > 0
        labels: { severity: critical }
        annotations: { summary: "outbox 有事件进入死信,数据可能缺失" }
      - alert: StorePermanentErrors
        expr: increase(linkx_store_insert_permanent_errors_total[5m]) > 0
        labels: { severity: critical }
      - alert: GatewayPushFailures
        expr: rate(linkx_gateway_push_slow_failed_total[5m]) > 10
        for: 5m
        labels: { severity: warning }
```

## 7. 已知边界(后续)

1. **消费端 span**:ingress→raw→sequencer→kafka-seq→store/pusher 的
   traceparent 注入/提取已接线;`obs.StartConsumerSpan` 还没有生产调用,
   消费段目前是独立 trace 起点。注意 sequencer 包刻意保持「只依赖标准库」,
   接线时应由 adapter/入口层处理上下文,避免把 otel 依赖带进状态机。
2. **exemplars**:Prometheus 侧暂未接 trace exemplar,指标到 trace 的跳转
   目前靠时间 + trace_id 搜索。
3. **metrics 只走 Prometheus pull**:不支持 OTLP push(与 trace 不同传输,
   这是有意的:指标通常由集群内 Prometheus 抓取)。
