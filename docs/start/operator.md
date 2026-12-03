---
id: start-operator
title: 运维 / 排障
type: start
status: active
area: docs
owners: shen
updated: 2026-12-04
review_after: 2027-06-04
related: runbook-deploy, runbook-alerts, runbook-incident, runtime-observability
---

# 运维 / 排障

> 目标:起得来、看得见、出问题知道先查哪。
> 先读:[部署](../runbooks/deploy.md) → [告警](../runbooks/alerts.md) →
> [排障](../runbooks/incident.md)。

## 常用入口

| 场景 | 文档 |
|---|---|
| 本地起全套环境 | [部署](../runbooks/deploy.md)、[e2e](../runbooks/e2e.md) |
| 上线/扩容/关停 | [部署](../runbooks/deploy.md) |
| 看指标、日志、trace | [观测](../reference/runtime/observability.md) |
| 配告警 | [告警手册](../runbooks/alerts.md) |
| 故障排查 | [排障手册](../runbooks/incident.md) |
| 定序卡住 / 跳号 | [定序运维](../reference/sequencer/operations.md) |
| 压缩/归档/冷读 | [冷归档](../reference/storage/archive.md) |
| 压测/容量 | [压测方法](../reference/runtime/bench-method.md) |

## 必须记住的故障语义

- **ack 有、历史没有**:store 消费者没开、组撞了、或还没追上;看
  `linkx_kafka_consumer_lag_group` 与 `stored_ts - ts`。
- **有推送没历史 / 有历史没推送**:两个独立消费者,分开查。
- **推送全是 offline**:`gateway_addr` 是否可达、端口是否等于 `grpc_listen`、
  两端 Redis 的 `addr/db/key_prefix` 是否同一套。
- **seq 跳号**:先看 `raw offset gap`;那是 raw 被截断或 topic 重建,数据丢失级。
- **outbox dead > 0**:事件重试超限进死信,状态已提交但通知永久丢失,人工补投。
- **store permanent errors > 0**:数据已缺失,不是“PG 抖动会自愈”。

## 上线前检查

- [ ] raw / kafka-seq 分区数一致,且与 `partition_count` 一致;
- [ ] raw 是 `LogAppendTime` + `cleanup.policy=delete` + 保留 ≥72h;
- [ ] 三个消费组不同(`linkx-sequencer` / `linkx-store` / `linkx-pusher`);
- [ ] `pusher.enabled` 时 `redis.addr` 与 `nats_url` 已配;
- [ ] 生产 `profile=prod` 时网关 TLS 已配,media 在 TLS 代理后;
- [ ] `/metrics`、`/healthz`、`/readyz` 可抓取;
- [ ] `sequencer.shutdown_timeout` ≥ `persist_timeout`。
