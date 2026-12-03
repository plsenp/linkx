---
id: runbook-alerts
title: 告警手册
type: runbook
status: active
area: ops
owners: shen
updated: 2026-12-04
review_after: 2027-06-04
related: runtime-observability, runbook-incident
---

# 告警手册

> TL;DR:最该先接的四类告警是消费 lag、store 永久错误、outbox 死信、pusher 放弃。
> 所有 `dead` / `permanent_errors` 都意味着**数据已缺失或事件已丢**,不是「等它自愈」。
> 适用:值班与告警规则维护 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 阈值是**起步值**,按实际流量调整;表中的持续时间与数值来自当前配置与交接文档。
- 分两级:`critical` 立即处理(数据缺失/死信),`warning` 观察并排期(滞后/抖动)。
- 先判断「是不是同一批数据在反复失败」:lag 大不等于丢数据,dead > 0 才是。
- 排障细节见 [排障手册](incident.md),指标定义见
  [可观测性](../reference/runtime/observability.md)。

## 步骤

### 1. 接警先做三件事

1. 确认告警的 `group` / `topic` / `instance`,判断影响面是单分区、单进程还是全链路。
2. 打开对应进程日志,按 `trace_id` 或 `grpc failed` 找同一时间窗的失败请求。
3. 看配套指标:lag 配 `processed_total`,死信配 `attempts` / `pending`,推送配
   `delivered` / `offline` / `push_slow_failed`。

不要在未确认检查点的情况下重启 sequencer;它的内存状态与 PG 快照是恢复依据。
`raw offset gap` 日志属于数据丢失级,直接升级。

### 2. 告警规则

| 告警 | 表达式 / 巡检 | 持续 | 级别 | 含义与首要动作 |
|---|---|---|---|---|
| `KafkaConsumerLagHigh` | `linkx_kafka_consumer_lag_group > 50000` | 10m | warning | 消费滞后;先看是哪个组、是否单分区卡住 |
| sequencer lag | 同指标,`group="linkx-sequencer"` | > 1m | warning | sequencer 卡住;查 worker 是否 fatal、NATS 回复是否超时 |
| `OutboxBacklog` | `linkx_outbox_pending > 10000` | 10m | warning | 事件积压;看 relay 是否在扫、Kafka 是否可写 |
| `OutboxDeadLetter` | `increase(linkx_outbox_dead_total[5m]) > 0` | 立即 | critical | 事件重试超限进死信,需人工补投 |
| `StorePermanentErrors` | `increase(linkx_store_insert_permanent_errors_total[5m]) > 0` | 立即 | critical | 永久错误被跳过,**数据已缺失**,需人工补 |
| store 畸形记录 | `linkx_store_invalid_total` 增长 | 5m | warning | 上游漏写 header 或客户端发畸形数据;记录被跳过但已提交 |
| store 重复 | `linkx_store_duplicates_total` 异常升高 | 5m | warning | offset 提交失败重放,或 rebalance 抖动;通常无害,骤增要查 |
| pusher 放弃 | `linkx_pusher_dead_total > 0` | 立即 | critical | 批次超 `retry_budget` 被放弃;消息仍在 `conv_msg`,但推送漏了 |
| pusher 预算耗尽 | `linkx_pusher_push_budget_exhausted_total` 增长 | 5m | warning | 单个网关黑洞拖住 `pushAll`;查网关可达性与 `push_timeout` |
| presence 脏 | `linkx_pusher_offline_total` 持续偏高 | 10m | warning | TTL 太长,或有网关刚崩过;不是「用户不在线」 |
| 网关推送失败 | `rate(linkx_gateway_push_slow_failed_total[5m]) > 10` | 5m | warning | 慢消费者或连接批量关闭;查 `linkx_gateway_failed_total` |
| 网关发送失败 | `linkx_gateway_failed_total` 持续偏高 | 5m | warning | 下游故障或客户端异常;配合 `sent_total` 看比例 |
| 认证断路器 | `linkx_auth_client_breaker_open > 0` | 1m | warning | 认证服务不可用,网关在走缓存/stale;用户可能无法新登录 |
| 连接配额拒绝 | `linkx_gateway_authed_rejected_total` 增长 | 5m | warning | 已认证连接被配额拒绝;查刷子或 `MaxAuthed*` 配置 |

`seq_ckpt.raw_offset` 落后 raw 末尾的巡检没有现成指标,用 SQL 对
`seq_ckpt` 与分区末端 offset 做差值;**超过 raw 保留期一半**就告警:快照长期失败,
重启会从过旧检查点恢复,可能丢数据。

### 3. 重点告警处置

#### 消费 lag 高

- 先区分「全组滞后」与「单分区滞后」。单分区通常是该分区处理卡住或 key 倾斜。
- sequencer:看 `linkx_sequencer_processed_total` 是否仍增长、`_pending_entries` /
  `_inflight` 是否堆积、日志有没有 `raw offset gap`。不要用「重启」代替定位。
- store:看 PG 写入延迟与 `linkx_store_insert_permanent_errors_total`;PG 持续故障会
  堵住分区,但不会丢数据,恢复后从检查点继续。
- pusher:看下游网关是否不可达、`push_budget_exhausted` 是否增长;pusher 有
  `retry_budget`,超时会主动放弃并提交。

#### store 永久错误 / 畸形记录

- 这是**数据缺失**告警,不是自愈类。按日志里的 `conv` / `seq` / `err` 定位记录。
- 永久错误来自约束或数据异常,重放不会变好;需要从上游补数据或人工修复。
- 畸形记录(缺 seq / 缺 sender)被跳过并提交,防止永远卡住分区;同时要修上游
  header 写入方,否则会持续产生。

#### outbox 死信

- 查 `conv_outbox` 的 `last_error` / `attempts` / `dead_ts`,确认是 Kafka 不可写、
  校验失败还是 sequencer 拒绝。
- 修复根因后人工补投;`cmid = evt-<outbox id>` 是稳定幂等键,重投不会产生两条。
- 只清 `dead_ts` 而不修根因,下一轮还会死信。

#### pusher 放弃 / offline 高

- `dead` 表示这批推送被放弃,但消息仍在 `conv_msg`;客户端重连后拉历史可补齐,
  所以优先恢复推送链路,而不是逐条补推。
- `offline` 高先查 gateway 的 `gateway_addr` 是否是 pusher 能拨到的地址、端口是否
  等于 `grpc_listen`、两端 Redis 的 `addr/db/key_prefix` 是否一致。
- 网关刚 `kill -9` 时,TTL(默认 90s)内还会被路由到死连接,`offline` 会短时升高;
  持续不降才是 presence 配置或 key 格式问题。

#### 认证断路器 / 连接拒绝

- `breaker_open` 说明认证服务不可用,缓存过期后新 token 无法认证;已缓存用户仍可
  重连(stale 窗口)。先恢复认证服务,再观察缓存命中与 stale 指标。
- `authed_rejected` 增长通常是连接配额被单 uid / 单 IP 刷满,或客户端重连风暴;
  查 `MaxAuthed*` 与来源 IP 分布,不要直接放大配额掩盖泄漏。

### 4. 恢复与升级

- **恢复判据**:lag 回落到基线并持续 10 分钟;`dead` / `permanent_errors` 不再增长;
  `outbox_pending` 回落;错误日志停止;关键业务消息端到端可收发。
- **升级**:sequencer 报 `raw offset gap`、store 永久错误持续出现、outbox 死信
  无法补投、大面积推送 offline 超过 TTL 窗口——立即升级到对应模块负责人。
- 处理完在告警上记录影响面与补数据结论;不要只点「已恢复」。

## 验证

```promql
linkx_kafka_consumer_lag_group
linkx_outbox_pending
increase(linkx_outbox_dead_total[5m])
increase(linkx_store_insert_permanent_errors_total[5m])
linkx_pusher_dead_total
linkx_pusher_offline_total
linkx_gateway_push_slow_failed_total
```

在预发触发一次测试告警(或临时把阈值调低),确认 Alertmanager 路由、静默和恢复通知
都生效;告警规则改动与指标改名必须在同一个 PR 内同步本表。

## 相关

- [可观测性](../reference/runtime/observability.md)
- [排障手册](incident.md)
- [部署手册](deploy.md)
