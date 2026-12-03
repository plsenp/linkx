# linkx 交接文档(2026-12)

> 范围:review-2026-11 两批 issue 修复 + 端到端性能压测优化。
> 基线:`main @ b8b0c3a`
> 配套文档:[review-2026-11.md](review-2026-11.md)(主报告)、[review-2026-11-verification.md](review-2026-11-verification.md)(复核)、[review-2026-11-issues.md](review-2026-11-issues.md)(issue 清单)、[bench.md](bench.md)(压测基线)、[observability.md](observability.md)(指标与告警)、[seq.md](seq.md)(定序不变量)。

## 1. 一句话状态

**17 个 P1、32 个 P2 全部处理完毕**(其中 3 条部分完成,见 §6),全仓 `go build` / `go vet` / `go test ./...` 绿;端到端压测完成三轮实验,瓶颈已从 pusher 单实例转移到**写路径的 Kafka produce ack 固定成本**,继续优化的空间主要落在部署/调优。

## 2. 本次工作概览

### 2.1 提交清单(按模块)

**P1(8 个提交)"清"全部 17 条**:

| 提交 | 模块 | 条目 |
|---|---|---|
| `89e897b` | gateway | GW-02/03/06 |
| `d7ac53d` | ingress | IN-01/02/04 |
| `084bf14` | conv | CV-01 |
| `93d8439` | sequencer | SQ-01/02 |
| `639a54d` | pusher | PU-01 |
| `098488a` | archive | AR-01/02 |
| `847b11f` | read | RD-01 |
| `5863280` | platform | PL-01~04 |

**P2(21 个提交)"清"全部 32 条**:

| 提交 | 模块 | 条目 |
|---|---|---|
| `a296fc2` | store | ST-01 毒消息识别与死信 |
| `c2b9521` | media | MD-01 Range/206、复用 Stat、5xx 与 404 区分 |
| `c75543c` | presence | PR-01/02 注册原子性 + 注销批量 + 错误分类 |
| `9a51450` | admin | AD-01 检索时间窗护栏 |
| `ab326a7` | gateway | GW-01/04/05 空闲超时、慢消费者计数、在线列表上限 |
| `e546e00` | ingress | IN-03 校验查询合并 + device 贯通 |
| `d235850` | conv | CV-02/03/04 outbox 积压/计数器/失效联锁 |
| `90ccafe` | pusher | PU-02/03 部分重试 + 离线发布采样 |
| `eec07db` | archive | AR-03/04 导出租约/去重配额 + GC 游标/并发 HEAD |
| `38b686c` | read | RD-02/03 字节预算分页 + gRPC 上限 + 流式下载/导出 |
| `eb64e17` | platform | PL-05/07 配置自检 + 逐跳超时/内存预算 |
| `b4f7e7a` | sequencer | SQ-03/05/06(复核后改造版) |
| `e3d706d` | docs | DOC-01 文档漂移 |
| `bb3d205` | observability | OB-03 日志采样 / NATS 连接名 |
| `272e671` | observability | OB-02 consumer lag / outbox 积压指标 |
| `fb6c8a6` | clients | CL-02 authclient 熔断/负缓存/日志采样 |
| `f195798` | sequencer | SQ-04 只读查询降级 |
| `05bae3e` | clients | CL-01 契约下沉(media 不再链入 gwx) |
| `aec4146` | observability | OB-01 异步链路 traceparent 接线 |
| `8bcda40` | wire | PL-06 入口子系统注册收敛 |
| `fa386d1` | e2e | PF-01 端到端压测基线 |

**压测与观测增强(本轮新增)**:

| 提交 | 内容 |
|---|---|
| `217c64c` | 多连接并发压测(找出饱和点 ~3.3k msg/s) |
| `875773a` | pusher 阶段耗时观测 |
| `060d963` | 水平扩 pusher 实例验证(吞吐 +41%,瓶颈转移) |
| `dd99500` | 写路径各模块阶段观测(gateway/ingress/sequencer/store) |
| `f7a58c6` | 修复 store 落库计时未生效 |
| `ca8e8c0` | sequencer reply 拆解观测(raw_age/emit_ack/reply) |
| `9638945` | Kafka producer linger 配置化 + 对比实验 |
| `678fc59` | 多 broker 验证(3 节点 KRaft)+ 实验结论 |
| `e3ccfed` | **pusher conv 级并行** |
| `b8b0c3a` | conv 并行实测结果 |

### 2.2 复核结论(重要背景,修 issue 前必读)

[review-2026-11-verification.md](review-2026-11-verification.md) 对 45 条原始 issue 的裁定:**属实 28 / 部分属实 16 / 不属实 1**。修复时按复核后的版本执行,几个关键修正:

- **SQ-03 撤回**(原 P1「单 poll goroutine 拖停 64 分区」不成立:队列 256、暂停阈值 193,`in <- batch` 不可达);其真实部分改记为 P2 内存/背压问题(已按 SQ-03 条目处理)。
- **franz-go 无 max.poll.interval 语义**(组管理与 poll 解耦,不 poll 不会被踢);PU-01 的论证已改写。
- **GW-01 降级 P2**(TCP keepalive 已覆盖大部分);**CV-01、PL-02 补充前提**。
- **2 条 P2 因果不成立改为防御性**(CV-03②、SQ-05 属不可达路径)。

### 2.3 刻意未做 / 降级的决策

| 项 | 决策 | 原因 |
|---|---|---|
| PL-06 入口生命周期收敛 | 未做 | 纯重构(消除 core/ingress 重复的 `g.Go` 样板),无行为收益,风险在关停顺序;已抽 `wire.Entry.Subsystems` 只做注册收敛 |
| GW-04 慢消费者驱逐 | 部分 | `gwx.Broadcast` 只返回首个错误,拿不到 per-conn 结果;已做失败计数,驱逐等 gwx 接口 |
| SQ-06 进程级指标累加器 | 部分 | 单实例指标够用;多实例汇总应走 Prometheus 聚合,不在进程内做 |
| PL-05 默认值单一来源 | 部分 | 启动自检已完成;默认值仍在 config 与各模块 setDefaults 两处 |
| 多 broker 生产验证 | 实验完成,结论「本机不可用于评估」 | 单 VM 资源竞争 + acks=all 副本确认,见 §5.3 |

## 3. 架构速览(接手必读)

- **两种部署形态**:形态 A(`cmd/core` 内嵌 store+pusher+sequencer)/形态 B(ingress/sequencer/store/pusher 独立);共享 `wire.Entry` 装配与 `app.Group` 生命周期。
- **写路径**:gateway → ingress(写 raw + 等 NATS seq 回复)→ sequencer(raw → kafka-seq)→ store(落库)/pusher(推送)。
- **关键不变量**(详见 [seq.md](seq.md)):
  - 同 conv 只落一个分区;同 conv 顺序 = 分区内 offset 顺序;
  - 推送是尽力而为:失败不阻塞消费,客户端重连按 seq 拉历史;
  - offset 提交是分区级位置,**不能按 conv 跳**——pusher 的 conv 并行也因此只在批内、提交仍是整批 barrier 后单点提交。
- **新增/修改的中立契约**:
  - `internal/authcontract`:Authenticator/ErrAuthFailed(取代 authclient→gateway 反向 import);
  - 各子系统自有的 `StageObserver` 小接口 + `wire.StageMetrics`(唯一知道 Prometheus 指标名的地方);
  - `pusher.Config.BatchConcurrency`(批内组间并行度,默认 8)。

## 4. 观测体系(新增)

### 4.1 指标清单

| 指标 | 类型 | 含义 |
|---|---|---|
| `linkx_pusher_stage_seconds{stage=recipients/routes/push/total}` | histogram | 推送各阶段耗时 |
| `linkx_ingress_stage_seconds{stage=produce/reply/send/total}` | histogram | 入口写 raw / 等 seq 耗时 |
| `linkx_sequencer_stage_seconds{stage=prefetch/process/snapshot/raw_age/emit_ack/reply/total}` | histogram | 定序各阶段(含 reply 拆解) |
| `linkx_store_stage_seconds{stage=insert}` | histogram | 落库耗时 |
| `linkx_gateway_stage_seconds{stage=send/revoke/total}` | histogram | 网关上行帧处理 |
| `linkx_kafka_consumer_lag{group,topic,partition}` / `_group{group,topic}` | gauge | 消费积压(每 15s 刷新,cmd/core、store、pusher、sequencer 各自上报) |
| `linkx_outbox_pending` / `outbox_attempts` / `outbox_failed_total` | gauge/counter | outbox 积压与重试压力 |
| `linkx_auth_client_{hits,misses,stale,upstream_failures,rejected,negative_hits}_total` + `auth_client_breaker_open` | counter/gauge | 认证缓存/熔断 |

### 4.2 接入方式

- 各 cmd 的 `obs.metrics.listen` 暴露 `/metrics`(e2e 配置分别为 59702 gateway / 59703 ingress / 59704 sequencer / 59705 store / 59706 pusher);
- `wire.StageMetrics(mx, name, help)` 返回 `StageObserver` 注入各子系统;指标关闭时返回 nil,调用点全部判空;
- HistogramVec 是**懒注册**的:没有流量时 `/metrics` 里不会出现该指标行(排查时先跑一轮流量)。

### 4.3 排查方法

端到端慢 → 先看 `ack p50/p99` 与 `push p50` → 再看各 stage 直方图定位到具体阶段(压测方法见 [bench.md](bench.md) 与 §7)。历史实例:reply 延迟 8ms 的拆解 = produce 5.0ms + reply 8.0ms(reply 内 emit_ack 4.7ms + 队列 ~3.3ms)。

## 5. 压测基线与瓶颈结论

完整数据与方法见 [bench.md](bench.md),这里只留结论:

### 5.1 方法

`e2e -bench N`(单连接串行)/ `e2e -bench-conns N -bench-per-conn M -bench-inflight K`(多连接流水线)/ 多实例 pusher(同消费组)。环境:本机 OrbStack(8 CPU / 7.8GiB),形态 B。

### 5.2 关键数据(单 broker)

| 场景 | 吞吐 | ack p50 | push p50 |
|---|---|---|---|
| 单连接串行 | 190 msg/s | 4.7ms | 4.8ms |
| 并发 64 对(串行 pusher) | ~3.3k msg/s | ~210ms | ~730ms |
| 并发 64 对(conv 并行 pusher) | **4.0–5.5k msg/s** | 181–243ms | **203–252ms** |
| 扩 pusher 到 4 实例(串行版) | 3.7k msg/s | ~220ms | 396ms |

### 5.3 瓶颈演化(重要)

1. **pusher 单实例串行**(0.57ms/批 × 1.58 条/批 ≈ 2.7k/s 上限)是第一个天花板;
2. **conv 级并行**把 push p50 从 730ms 压到 203ms、吞吐 +20~70%,但瓶颈随即转移到**写路径**;
3. 写路径 = 两次 Kafka produce 的 ack 成本(ingress 写 raw 4-5ms + sequencer emit_ack 4-6ms,含 2ms linger);linger 调参无显著收益;
4. 多 broker(本机 3 节点 RF=3 acks=all)**反而变慢**(produce 4→27ms):副本确认 + 3 JVM 内存竞争,不能用于评估生产收益;
5. **结论**:业务代码侧的优化空间已基本用尽;继续提吞吐属于部署/调优(Kafka broker 资源、副本策略、减少 produce 次数)。

## 6. 遗留问题与建议(按优先级)

1. **群消息扇出压测**(1k/10k 成员):单聊与群消息的瓶颈点不同(同 conv 内串行是硬约束),尚未验证;这是目前唯一「没数据」的主要场景。
2. **生产部署验证**:多 broker 跨机 + RF=3 下的真实 produce ack;`acks`/`min.insync.replicas` 按消息重要性分级;Kafka broker 资源是否充足。
3. **3 个部分完成项**的深水区:GW-04(需 gwx Broadcast 批量返回接口)、SQ-06(进程内累加器 vs Prometheus 聚合)、PL-05(默认值单一来源)。
4. **gwx 外部依赖**:CI 固定 SHA `59333b6faf704bb837eb2f084e61af218d0569b4`,需要 gwx 作者 `git tag v0.1.0 && git push --tags` 并确认;否则 CI 靠 SHA 锁。
5. **PL-06 重构**(可选):入口生命周期进一步收敛,纯可读性收益。
6. **e2e 环境维护**:authmock token 表(131 个)与多实例 pusher 配置是实验遗留,已入库;长期可作为「压测环境预设」保留或清理。

## 7. 常用命令

```bash
# 构建 / 测试(默认 GOCACHE 会被沙箱拒写,统一用仓库内缓存)
GOCACHE=$PWD/.tmp/gocache go build ./...
GOCACHE=$PWD/.tmp/gocache go test -count=1 ./...
GOCACHE=$PWD/.tmp/gocache go vet ./...

# e2e(形态 A:core+gateway;形态 B:5 进程)——完整说明见 e2e/README.md
cd e2e && docker compose up -d && ./reset.sh --keep
go build -o bin/core ../cmd/core && go build -o bin/gateway ../cmd/gateway
./bin/authmock -config authmock.json & ./bin/media -config media.json &
./bin/core -config core.json & ./bin/gateway -config gateway.json &
./bin/e2e                         # 52 条断言套件
./bin/e2e -bench 1000             # 单连接压测
./bin/e2e -bench-conns 64 -bench-per-conn 100 -bench-inflight 16  # 并发压测

# 多实例 pusher 验证
./bin/pusher -config pusher.json & ./bin/pusher -config pusher2.json &
# 多 broker 实验(独立集群,端口 57909/57910/57911)
docker compose -p linkx-k3 -f kafka-cluster.yml up -d
KAFKA_CONTAINER=linkx-k3-kafka1-1 KAFKA_BOOTSTRAP=kafka1:29092 \
  KAFKA_REPLICATION_FACTOR=3 ./reset.sh --keep
```

## 8. 坑与注意事项

- **e2e 残留进程会污染实验**:多实例 pusher 实验后残留的第二个 pusher 与主实例同组,各分一半分区,表现为「推送只到一半/超时」。实验前先 `pgrep -fl "bin/(pusher|ingress|...)"` 清理。
- **bench 的 cmid 必须每次运行唯一**(工具已带 runID 前缀);服务端按 (conv,sender,cmid) 去重,重复 cmid 会拿到原 seq 但不重推,复跑时表现为「等不到 push」。
- **metrics 是懒注册的**:无流量时 `/metrics` 看不到 histogram 行——验证采集前先跑一轮流量。
- **e2e 超时配置**:`sequencer.shutdown_timeout` 必须 ≥ `persist_timeout`(SQ-06 启动校验),e2e 配置已对齐 20s。
- **producer_linger_ms**:默认 2ms;调 0 可降 emit_ack ~0.7ms 但增加 broker 请求数;5ms 无收益(见 bench.md 实验)。
- **push 是尽力而为**:压测里「超时」不等于丢消息,客户端重连按 seq 拉历史补齐;排查丢消息先看 store 落库与客户端 seq 连续性。
- **多 broker 实验的集群已停**,默认单 broker 容器(`linkx-e2e-kafka-1`)与配置已恢复;`e2e/kafka-cluster.yml` 仅在实验时使用。

## 9. 代码地图(新增/重要文件)

| 路径 | 说明 |
|---|---|
| `internal/authcontract/` | 认证契约中立包(CL-01) |
| `internal/wire/stages.go` | StageObserver 统一实现(指标埋点) |
| `internal/pusher/consumer.go` | conv 分组/并行/失败组重试/批级 barrier 提交 |
| `internal/pusher/pusher.go` | 阶段耗时观测 + BatchConcurrency |
| `internal/wire/metrics.go` | 各模块指标注册(pusher/ingress/sequencer/store/gateway 直方图) |
| `internal/wire/entry.go` | Entry.Subsystems(PL-06 注册收敛)、ingress 双层埋点接线 |
| `internal/wire/seqrun/runner.go` | sequencer 装配(linger/观测透传) |
| `migrations/0012~0017` | 本轮新增迁移(导出/GC/索引等) |
| `e2e/bench.go` | 单连接 + 多连接压测模式 |
| `e2e/kafka-cluster.yml` | 3 节点 KRaft 多 broker 实验集群 |
| `e2e/pusher2/3/4.json` | 多实例 pusher 实验配置 |
| `docs/bench.md` | 压测方法、全部基线、实验结果与结论 |
