# linkx Review 2026-11 — 可认领 Issue 清单

> 状态:**历史快照(2026-11),不再随代码更新**。由 [docs/review-2026-11.md](review-2026-11.md)
> 拆分而来的一次性清单,未修改任何业务代码。清单内 49 条 issue 已在 2026-12
> 全部处理完毕(其中 3 条部分完成);逐项完成情况与遗留待办以
> [docs/handover-2026-12.md](handover-2026-12.md) 为准。本文的 checkbox
> 未逐条回填,保留为排期与验收标准记录。
> 审查日期:2026-11-29;复核修订:2026-11-30(依据独立复核结论修正,修订说明见文末「复核修订记录」)。
> 基线:HEAD `0a120fe`(审查与复核同一基线)。
> 读者:准备认领 issue 的维护者 / 各模块 owner。

---

## 使用说明

- 每条 issue 独立可认领,包含:**ID / 优先级 / 模块 / 文件范围 / 证据 / 问题 / 验收标准 / 实现建议 / 测试 / 依赖 / 预估**。建 issue tracker 条目时可直接复制标题与正文。
- **优先级**:`P1` = 上生产前应修(安全 / 可用性 / 静默错误 / 发布阻断);`P2` = 排期改进(性能 / 可维护性 / 可观测性)。本清单无 P0。
- **认领前先看「文件范围」**:同一模块内多条 issue 可能改同一文件,建议按「依赖」列串行,或把同文件条目打成一个批次认领,避免并行分支冲突。
- **预估**单位为人日,前提是认领者已读过相关模块与 [docs/style.md](style.md);不含 review、联调、灰度。
- **验证口径**沿用 [docs/style.md](style.md):关键路径用例要反向验证(去掉修复后测试必须失败);集成测试用环境变量开关,未配置时 `t.Skip`。
- 报告章节编号(§2/§3/§4)指向 [docs/review-2026-11.md](review-2026-11.md) 的对应小节。
- 标有 `复核修正` 的条目:2026-11-30 复核后调整了结论、严重度或因果链;认领时以本清单的修订后描述为准。

**汇总**:49 个 issue,合计约 48 人日;其中 P1 17 个(约 19.5 人日),建议按 §6 的顺序先清 P1。

---

## 汇总表

| ID | 模块 | 优先级 | 标题 | 文件范围 | 预估 | 依赖 |
|---|---|---|---|---|---|---|
| GW-01 | gateway | P2 | 服务端空闲超时与死连接回收(复核降级) | `internal/gateway/server.go`、`handler.go`、`cmd/gateway` | 0.5 | — |
| GW-02 | gateway | P1 | 已认证连接配额(全局 / 每 uid / 每 IP) | `internal/gateway/server.go`、`handler.go`、`cmd/gateway` | 1 | 与 GW-01 同文件 |
| GW-03 | gateway | P1 | 成员/会话列表按帧预算截断 + reply 编码失败可见 | `internal/gateway/conv.go`、`read.go`、`handler.go` | 1 | — |
| GW-04 | gateway | P2 | 上下行帧上限对称性 + 慢消费者驱逐与指标 | `internal/gateway/handler.go`、`push.go` | 1 | — |
| GW-05 | gateway | P2 | PushService 扇出零分配 + uids 上限 | `internal/gateway/push.go` | 0.5 | 依赖 gwx `Registry.ForEach` |
| GW-06 | gateway | P1 | Redis 启动不可达时降级而非拒启(复核新增) | `cmd/gateway/main.go`、`internal/presence` | 0.5 | — |
| IN-01 | ingress | P1 | 区分「确定未写 raw」与「可能已写」的错误语义 | `internal/ingress/service.go`、`send_as_service.go`、`internal/clients/ingressclient`、`internal/gateway/handler.go` | 1 | — |
| IN-02 | ingress | P1 | NATS 抖动时写路径快速失败 + 依赖定级 | `internal/ingress/ingress.go`、`internal/wire/config.go`、`cmd/gateway` | 1 | — |
| IN-03 | ingress | P2 | 校验查询合并 + device 贯通 | `internal/ingress/rules.go`、`ingress.go`、`internal/kafkawire`、`internal/seqmsg` | 0.5 | — |
| IN-04 | ingress | P1 | SendAsService/UpdateCardState 的 body 上限(复核新增) | `internal/ingress/service.go`、`send_as_service.go`、`internal/wire/config.go` | 1 | 与 GW-04 相关 |
| CV-01 | conv | P1 | relay 失败处置:退避/死信/attempts 上限(复核拆分) | `internal/conv/relay.go`、`store.go`、`queries/outbox.sql` | 1 | 与 CV-02 同文件 |
| CV-02 | conv | P2 | outbox 读取/标记一致性:死代码清理 + CAS + 指标 | `internal/conv/store.go`、`queries/outbox.sql`、`relay.go` | 0.5 | 依赖 CV-01 |
| CV-03 | conv | P2 | 成员缓存与分区代次绑定(rebalance 清理) | `internal/conv/membercache.go`、`internal/pusher/consumer.go` | 0.5 | — |
| CV-04 | conv | P2 | relay 检查 `res.Invalid`(防御性,当前不可达) | `internal/conv/relay.go` | 0.5 | 与 CV-01 同文件 |
| SQ-01 | sequencer | P1 | stop() 恢复被暂停分区(pause 状态跨 rebalance 残留) | `internal/sequencer/adapter/kafkarun/runner.go` | 0.5 | — |
| SQ-02 | sequencer | P1 | 待持久化状态硬上限 + 背压 | `internal/sequencer/worker.go`、`types.go` | 1 | — |
| SQ-03 | sequencer | P2 | dispatch 队列按字节限流(复核改写,原「poll 停摆」撤回) | `internal/sequencer/adapter/kafkarun/runner.go`、`worker.go` | 0.5 | — |
| SQ-04 | sequencer | P2 | 只读查询失败降级 + Claim 去重窗口懒加载 | `internal/sequencer/worker.go`、`adapter/pgstore` | 1 | — |
| SQ-05 | sequencer | P2 | onAssigned/handle/claim 生命周期加固(防御性) | `internal/sequencer/adapter/kafkarun/runner.go` | 0.5 | 与 SQ-03 同文件 |
| SQ-06 | sequencer | P2 | 指标累加器、fencing 告警、超时预算与全局 prune 拆分 | `internal/sequencer/worker.go`、`adapter/kafkarun`、`adapter/pgstore`、`internal/wire/seqrun` | 1 | — |
| PU-01 | pusher | P1 | push 阶段预算 + PollRecords 限批(复核修正 franz-go 论证) | `internal/pusher/consumer.go`、`pusher.go` | 1 | 与 ST-01 共享方案 |
| PU-02 | pusher | P2 | 批内部分失败只重试剩余子批 | `internal/pusher/consumer.go`、`pusher.go` | 1 | — |
| PU-03 | pusher | P2 | 离线触达批量发布 / 日志采样 + 成员缓存文档 | `internal/pusher/offline.go`、`README.md` | 0.5 | — |
| ST-01 | store | P2 | 毒消息识别与死信,避免无限重试停摆 | `internal/store/consumer.go`、`store.go` | 1 | 与 PU-01 共享方案 |
| AR-01 | archive | P1 | loadMonth 流式/分块 + 单对象上限 | `internal/archive/writer.go`、`blob.go` | 2 | — |
| AR-02 | archive | P1 | sealedMonths 改为 oldest-first + 归档水位持久化 | `internal/archive/writer.go`、`tasks.go` | 1 | 依赖 AR-01 |
| AR-03 | archive | P2 | 导出租约续租 + 任务去重唯一约束/配额 | `internal/archive/exporter.go`、`tasks.go`、`migrations/0008_cold.sql` | 1 | — |
| AR-04 | archive | P2 | GC 悬空对象扫描游标 + 并发 HEAD;listConvs EXPLAIN | `internal/archive/gc.go`、`writer.go` | 1.5 | — |
| MD-01 | media | P2 | 下载 Range/206、复用 Stat、5xx 与 404 区分 | `internal/media/media.go`、`internal/archive/blob.go` | 1 | — |
| PR-01 | presence | P2 | 注册原子性(HSET+HEXPIRE) | `internal/presence/presence.go` | 0.5 | — |
| PR-02 | presence | P2 | 注销批量合并 + HEXPIRE 错误分类 | `internal/presence/presence.go`、`internal/gateway/handler.go` | 0.5 | 与 PR-01 同文件 |
| RD-01 | read/history | P1 | ListDialogs 成员计数索引/冗余列 + LIMIT | `internal/read/service.go`、`queries/read.sql`、`migrations/0003_conv.sql` | 1 | — |
| RD-02 | read/history | P2 | history 按字节预算分页 + gRPC 收发上限 | `internal/history/service.go`、`internal/gateway/handler.go`、`internal/app` | 1 | — |
| RD-03 | read/history | P2 | 下载时限/续传 + 导出流式 | `internal/history/download.go`、`internal/archive/exporter.go` | 1 | 与 AR-01 相关 |
| CL-01 | clients | P2 | 契约下沉,消除 client 反向 import | `internal/clients/*`、`internal/deliver` | 1.5 | — |
| CL-02 | clients | P2 | authclient 熔断/负缓存/日志采样 | `internal/clients/authclient/client.go` | 1 | — |
| AD-01 | admin | P2 | 消息检索的 sender/kind 过滤无索引(复核新增) | `internal/admin/store.go`、`migrations/0006_msg.sql` | 0.5 | — |
| PL-01 | platform | P1 | gwx 可复现构建(tag / 真实版本 / CI 锁 SHA) | `go.mod`、`.github/workflows/ci.yml`、`e2e.yml` | 1 | 跨仓库 |
| PL-02 | platform | P1 | migrations 版本治理 + 空库全链迁移 CI | `migrations/`、`e2e/reset.sh`、`.github/workflows/ci.yml` | 2 | — |
| PL-03 | platform | P1 | TLS 默认强制 + 服务间 mTLS 规划 | `cmd/gateway`、`cmd/media`、`internal/clients/*`、`internal/caller` | 2 | 与 CL-01 相关 |
| PL-04 | platform | P1 | 统一 cmd 进程骨架 + 修 archiver 退出码/-mode | `cmd/*`、`internal/app`、`internal/wire` | 1.5 | — |
| PL-05 | platform | P2 | 配置默认值单一来源 + 跨进程一致性自检 | `internal/wire/config.go`、`cmd/*/main.go` | 1 | 依赖 PL-04 |
| PL-06 | platform | P2 | wire.Entry 生命周期收敛 | `internal/wire/entry.go`、`cmd/core`、`cmd/ingress` | 1 | 依赖 PL-04 |
| PL-07 | platform | P2 | 逐跳超时预算 + 内存默认值上限校验 | `internal/wire/config.go`、`internal/gateway`、`internal/ingress`、`internal/sequencer` | 0.5 | — |
| OB-01 | observability | P2 | 异步链路 traceparent 接线 | `internal/obs`、`internal/ingress`、`internal/sequencer`、`internal/store`、`internal/pusher` | 2 | — |
| OB-02 | observability | P2 | consumer lag / outbox 积压 / 推送失败指标 | `internal/wire/*metrics*`、`internal/store`、`internal/pusher`、`internal/conv` | 1 | 与 CV-02 相关 |
| OB-03 | observability | P2 | 日志采样 / NATS 连接名 / 指标语义修正 | `internal/ingress/ingress.go`、`internal/obs/grpc.go`、`internal/wire/seqrun` | 0.5 | — |
| PF-01 | performance | P2 | 端到端压测基线(形态 A/B) | `e2e/`、`Makefile`、`docs/` | 3 | 需要中间件环境 |
| DOC-01 | docs | P2 | 文档漂移修正(已知限制 / 版本号 / 模块表) | `README.md`、`HANDOVER.md`、`docs/*.md` | 0.5 | — |

---

## gateway(接入层)

### GW-01 [P2] 服务端空闲超时与死连接回收(复核降级:原 P1)

- **背景**:认证后的连接没有服务端读空闲超时。**复核修正**:「半开连接永久驻留」不成立——客户端进程被杀会走 FIN/RST 立刻 EOF;NAT 黑洞由 TCP keepalive 兜底(Go `net.Listen` accept 连接默认开启,`TCP_KEEPIDLE=15s`,最迟数分钟判死);推送侧 gwx std 默认 10s 写超时也会关连接。「永久」只在「L4 代理替后端保活 TCP 且无 idle 超时」的部署前提下成立。真实问题是回收窗口偏长(分钟级)且不可配置、关停原因不可观测。
- **证据**:[internal/gateway/server.go:179-192](../internal/gateway/server.go)(`transportOptions` 未设 `std.WithIdleTimeout`;gwx 该选项默认 0=不设);[internal/gateway/handler.go:279-281](../internal/gateway/handler.go)(Ping 只被动回 Pong);gwx `reaper.go` 只做鉴权超时与未鉴权闸门,不做已认证连接的空闲回收。
- **验收标准**:
  - [ ] 新增 `idle_timeout` 配置(默认 90–120s),空闲连接被关闭并走 `OnClose` 注销 presence;
  - [ ] 显式设置 TCP keepalive(或按 `LastActive` 巡检 Kick),并在部署文档写明 L4 保活前提;
  - [ ] 关闭原因指标可区分 idle 超时;
  - [ ] 单测:不再读的连接在超时后被回收,presence 条目被删除。
- **实现建议**:`transportOptions` 里 `std.WithIdleTimeout(d)`;或 Handler 侧按 `LastActive` 巡检 Kick。
- **文件范围**:`internal/gateway/server.go`、`internal/gateway/handler.go`、`cmd/gateway/main.go`。
- **依赖**:与 GW-02 同文件,建议同一批次。
- **预估**:0.5 人日。

### GW-02 [P1] 已认证连接配额(全局 / 每 uid / 每 IP)

- **背景**:`MaxUnauth`/`MaxUnauthPerIP` 只覆盖未认证阶段;认证后即出闸,单个有效 token 循环换 device 即可无限建连,fd/内存、presence hash、单条 Push 扇出全部线性放大。
- **证据**:[internal/gateway/server.go:54-55](../internal/gateway/server.go);[internal/gateway/handler.go:313-324](../internal/gateway/handler.go)(device 客户端自报、缺省 `unknown`);gwx `Bind` 只顶同 device。
- **验收标准**:
  - [ ] 可配置全局 / 每 uid / 每 IP 的已认证连接上限,超限按协议 Kick 并计数;
  - [ ] 单测覆盖「同 uid 多 device 超限」「同 IP 多 uid 超限」「正常滚动重连不误杀」;
  - [ ] 指标:`gateway_authed_connections`(需从零加;`Server.Online()` 已实现但全仓无调用)与超限拒绝计数。
- **实现建议**:`OnAuthed` 里做配额检查,复用 `Registry` 的 uid 视图;IP 取 `RemoteAddr`(注意 L4 代理保留源 IP 的部署差异,写进注释)。
- **文件范围**:`internal/gateway/server.go`、`internal/gateway/handler.go`、`cmd/gateway/main.go`。
- **依赖**:与 GW-01 同文件。
- **预估**:1 人日。

### GW-03 [P1] 成员/会话列表按帧预算截断 + reply 编码失败可见

- **背景**:codec payload 上限 64KB;`CMD_CONV_MEMBERS` 全量返回成员、`CMD_DIALOGS` 全量返回会话,超限时 `c.Send` 编码失败被 `h.reply` 以 Debug 吞掉 —— 客户端永远收不到应答且无任何告警。**复核实测**:成员约 4681 个即超 64KB(单条约 14B),万人群的产品定位下必然触发。
- **证据**:[internal/gateway/conv.go:163-195](../internal/gateway/conv.go)、[internal/gateway/read.go:84-102](../internal/gateway/read.go)、[internal/gateway/handler.go:657-666](../internal/gateway/handler.go);对比 `handleHistory` 已有帧预算逻辑([handler.go:443-503](../internal/gateway/handler.go))。`read.go` 注释「200 会话≈6KB」基于加 `name/avatar` 前的旧假设(实测单条约 110B,约 595 条即超限)。
- **验收标准**:
  - [ ] `CMD_CONV_MEMBERS`、`CMD_DIALOGS` 按帧字节预算截断或分页,响应带 `has_more`/游标;
  - [ ] `reply` 编码失败降级为小错误帧 + `Warn` 日志 + 指标计数;
  - [ ] 单测:成员恰好超 64KB 时客户端收到合法截断结果而非超时。
- **实现建议**:抽出与 history 相同的 `frameBudget` 辅助函数;成员列表优先按 uid 截断并在末尾给 `next_uid`。
- **文件范围**:`internal/gateway/conv.go`、`internal/gateway/read.go`、`internal/gateway/handler.go`。
- **依赖**:无。
- **预估**:1 人日。

### GW-04 [P2] 上下行帧上限对称性 + 慢消费者驱逐与指标

- **背景**:① 上行 `SendRequest` 与下行 `Push` 信封共用 64KB 上限,但下行多 seq/sender/ts/kind/cmid。**复核修正**:帧差窗口只有 1–25 字节且取决于 cmid 长度(cmid 32–36B 时下行反而更小);文本消息受 `ContentRules` 4000 rune 限制(约 4–12KB)根本到不了 64KB 边界,只有 custom/card 等无长度规则内容可触发。② `Broadcast` 的慢消费者只计数不驱逐,连接「在线」却持续丢帧。
- **证据**:[internal/gateway/handler.go:334-353](../internal/gateway/handler.go)、[internal/gateway/push.go:62-69](../internal/gateway/push.go)、[internal/gateway/push.go:101-106](../internal/gateway/push.go);gwx 契约 `ErrSlowConsumer` = 帧未入队、连接存活。
- **验收标准**:
  - [ ] 上行 body 限制预留下行信封余量(或 push 侧自适应重定界),临界消息两端行为一致;
  - [ ] 连续 `ErrSlowConsumer` 达阈值 Kick/关闭连接并暴露计数;
  - [ ] 单测:临界 payload 上行入库后能被推送。
- **文件范围**:`internal/gateway/handler.go`、`internal/gateway/push.go`。
- **依赖**:无。
- **预估**:1 人日。

### GW-05 [P2] PushService 扇出零分配 + uids 上限

- **背景**:每条消息对每个 uid 调 `Registry.Sessions`(单端也返回新切片 + 一次分片锁),万人群 = 约 1 万次堆分配 + 1 万次锁;gwx 已提供为零分配设计的 `Registry.ForEach`。gRPC 请求的 uids 无上限,4MB 请求可放大 make/map 预分配。
- **证据**:[internal/gateway/push.go:79-97](../internal/gateway/push.go)。
- **验收标准**:
  - [ ] device 为空时走 `Registry.ForEach` 收集连接,不产生每 uid 切片分配;
  - [ ] `PushRequest.uids` 设上限并在超限时返回 `InvalidArgument`;
  - [ ] benchmark:万人群单次 Push 分配次数下降一个量级。
- **文件范围**:`internal/gateway/push.go`。
- **依赖**:gwx `Registry.ForEach`(已存在)。
- **预估**:0.5 人日。

### GW-06 [P1] Redis 启动不可达时降级而非拒启(复核新增)

- **背景**:`setupPresence` 注释明确承诺「启动时连不上 Redis → 只记日志,不退出」,但 `rueidis.NewClient` 在拨号失败时返回 error,代码直接 `return nil, fmt.Errorf(...)`,网关启动失败。注释与代码矛盾,且与「Redis 的一次重启会让所有网关节点起不来」的初衷相反。
- **证据**:[cmd/gateway/main.go:227-266](../cmd/gateway/main.go)(`NewClient` 失败即 return err;只有后续 `reg.Check` 失败才 Warn);rueidis `newSingleClient` 里 `conn.Dial()` 失败返回 error。
- **验收标准**:
  - [ ] Redis 启动瞬间不可达时网关仍能启动(在线状态降级为「本实例不参与」并记录 Warn),或显式提供 fail-closed 开关并写进文档;
  - [ ] 单测:mock 一个连不上的 Redis 地址,断言启动路径不返回 error;
  - [ ] 指标/日志可区分「Redis 启动不可达」与「运行期不可用」。
- **文件范围**:`cmd/gateway/main.go`、`internal/presence/`。
- **依赖**:无。
- **预估**:0.5 人日。

---

## ingress(写入口)

### IN-01 [P1] 区分「确定未写 raw」与「可能已写」的错误语义

- **背景**:校验组件故障(PG 查询失败)返回 `codes.Unavailable`;网关 `handleSend` 对任何 error 一律回 `CodeTimeout` 并 `return error` 让连接排空关闭。校验失败**确定未写 raw**,无需断连;PG 抖动会放大成所有在途连接被关 + 重连/重新认证风暴。**复核补充**:`handleSend` 的 `errors.Is(err, context.Canceled)` 分支在 ingressclient 路径不可达(gRPC 返回 `*status.Error`),关停时仍回 CodeTimeout。
- **证据**:[internal/ingress/send_as_service.go:109](../internal/ingress/send_as_service.go)、[internal/gateway/handler.go:347-365](../internal/gateway/handler.go);`res.Invalid` 分支在 ingressclient 路径也不可达。
- **验收标准**:
  - [ ] 明确约定「确定未写」对应的错误码(如 `Unavailable` + 可重试语义)与「可能已写」(`ErrReplyTimeout`);
  - [ ] 网关只对后者断连,前者回可重试错误帧并保持连接;
  - [ ] 单测:校验失败时连接不断、可继续发送;produce 超时后连接按协议关闭。
- **实现建议**:在 `deliver` 包里加错误分类类型(或 gRPC status detail),gateway 用 `errors.As` 判断,而不是比较 code。
- **文件范围**:`internal/ingress/service.go`、`internal/ingress/send_as_service.go`、`internal/clients/ingressclient/client.go`、`internal/gateway/handler.go`。
- **依赖**:无。
- **预估**:1 人日。

### IN-02 [P1] NATS 抖动时写路径快速失败 + 依赖定级

- **背景**:文档称 NATS「只是加速通道,丢了不影响正确性」,但 `Send` 在 produce 后同步等 NATS 回 seq(默认 5s):NATS 抖动时每条消息等满超时后失败,网关据此断连。正确性无损,但写路径整体不可用,p99 与重连风暴叠加。
- **证据**:[internal/ingress/ingress.go:96-110](../internal/ingress/ingress.go)、[internal/ingress/ingress.go:168-186](../internal/ingress/ingress.go)。
- **验收标准**:
  - [ ] NATS 不可用/断连时 `Send` 快速失败(而非等满 5s),错误可识别;
  - [ ] 部署文档与告警把 NATS 列为写路径关键依赖(README「已知限制」补充可用性说明);
  - [ ] 指标:`ingress_seq_reply_timeout_total` 与 NATS 连接状态。
- **实现建议**:监听 NATS 断连事件,进入 fail-fast 模式(`ErrReplyTimeout` 立即返回或短超时);恢复后自动退出。
- **文件范围**:`internal/ingress/ingress.go`、`internal/wire/config.go`、`cmd/gateway/main.go`、`README.md`。
- **依赖**:无。
- **预估**:1 人日。

### IN-03 [P2] 校验查询合并 + device 贯通

- **背景**:① 每条群消息两次串行 PG 点查(`IsBanned` 再 `LoadMemberView`),可合并为一条 `LEFT JOIN user_ban`,1 万 QPS 群消息从 2 万点查/s 降到 1 万;② Kafka headers 只写 sender/cmid/reply/kind,`m.Device` 被丢弃,风控/多端策略拿不到设备标识。
- **证据**:[internal/ingress/rules.go:69-97](../internal/ingress/rules.go)、[internal/ingress/ingress.go:152-161](../internal/ingress/ingress.go)、[internal/deliver/deliver.go:59](../internal/deliver/deliver.go)。
- **验收标准**:
  - [ ] 群消息校验合并为一次查询,语义不变(封禁优先、错误码不变);
  - [ ] 新增 `kafkawire.HdrDevice` 并贯通 `seqmsg`/store(或删除该死字段,二选一并写进注释);
  - [ ] 现有 `ingress` 单测全绿 + 新增「封禁 + 非成员」组合用例。
- **文件范围**:`internal/ingress/rules.go`、`internal/ingress/ingress.go`、`internal/kafkawire/`、`internal/seqmsg/`、`internal/deliver/`。
- **依赖**:无。
- **预估**:0.5 人日。

### IN-04 [P1] SendAsService/UpdateCardState 的 body 上限(复核新增)

- **背景**:`SendAsService`/`UpdateCardState` 的 gRPC 入口没有 body 大小检查(gRPC 默认 4MB),可写入 >64KB 的 content。该消息**永远推不出去**(PushService 整条 `InvalidArgument`,pusher 不重试)、**正常翻页也拿不到**(`handleHistory` 单条超帧直接 `CodeInternal`)。`handler.go:483` 注释「ingress 侧也拦 MaxPayload」对 gRPC 路径不成立。
- **证据**:[internal/ingress/service.go:99](../internal/ingress/service.go)(`deliverContent` 只做 proto 解析与校验,无长度检查)、[internal/ingress/send_as_service.go:24](../internal/ingress/send_as_service.go);[internal/gateway/push.go:40-45](../internal/gateway/push.go)(超 `maxPayload` 整条 `InvalidArgument`);[internal/gateway/handler.go:477-490](../internal/gateway/handler.go)(单条超帧 `CodeInternal`)。
- **验收标准**:
  - [ ] gRPC 写入口对 `Content` 大小设上限(≤ 下行帧预算),超限返回 `InvalidArgument` 且不落 raw;
  - [ ] 或让 push/history 对大消息降级(截断/外链)并写进协议文档;二选一,不能留「可入库但不可读」的窗口;
  - [ ] 单测:>64KB content 从 `SendAsService` 进入时被明确拒绝。
- **文件范围**:`internal/ingress/service.go`、`internal/ingress/send_as_service.go`、`internal/wire/config.go`、`internal/gateway/`(错误语义)。
- **依赖**:与 GW-04(帧预算)相关。
- **预估**:1 人日。

---

## conv(会话状态 / outbox)

### CV-01 [P1] relay 失败处置:退避/死信/attempts 上限(复核拆分)

- **背景**:任何 Send 错误都返回 `deliverStop`,下一轮仍从同一条开始;`attempts` 只增不读,无退避/死信/prune 上限,一条坏记录可让所有会话的 outbox 停摆且表无限增长。**复核补充**:可达毒素是「`SetMute` 的 reason 无长度上限 → 超 broker `max.message.bytes` 的 ConvEvent 让 produce 永久失败」;`res.Busi` 在 relay 路径不可产生。① 的 `res.Invalid` 检查拆到 CV-04。
- **证据**:[internal/conv/relay.go:196-212](../internal/conv/relay.go)、[internal/conv/relay.go:228-277](../internal/conv/relay.go)、[internal/conv/store.go:530-542](../internal/conv/store.go)(attempts 只写不读)、[internal/conv/queries/outbox.sql](../internal/conv/queries/outbox.sql)、`SetMute` 的 reason 路径(`service.go:269-271` → `store.go:312-320`)。
- **验收标准**:
  - [ ] 失败记录有指数退避(`next_attempt_ts`)与 attempts 上限,超限转死信/告警,不再无限重试;
  - [ ] `PruneOutbox` 对未投递行有上限策略(或明确只 prune 已 sent 行并写出理由);
  - [ ] 单测:坏记录不会阻塞其他会话;超限记录进入死信。
- **文件范围**:`internal/conv/relay.go`、`internal/conv/store.go`、`internal/conv/queries/outbox.sql`、`migrations/`(新增列)。
- **依赖**:与 CV-02 同文件,建议同批次。
- **预估**:1 人日。

### CV-02 [P2] outbox 读取/标记一致性:死代码清理 + CAS + 指标(复核修正)

- **背景**:① `LoadUnsentOutboxByConv` 漏映射 `Seq`。**复核修正**:`seq` 与 `sent_ts` 在同一条 UPDATE 写入,`sent_ts=0` 的行 `seq` 恒为 0,`relay.deliverOne` 的 `row.Seq > 0` 短路是**死代码**(migration 0012 的意图「Send 成功但标记失败→凭 seq 跳过 produce」在实现上无法发生),漏映射无行为后果;② `MarkOutboxFailed` 无 `sent_ts=0` 条件,请求路径与 relay 并发时失败方会覆盖已投递行的 attempts/last_error(无正确性后果,仅污染统计);③ 多实例 relay 无抢占,重复 produce 约等于实例数,但没有指标。
- **证据**:[internal/conv/store.go:495-515](../internal/conv/store.go)、[internal/conv/queries/outbox.sql:39-46](../internal/conv/queries/outbox.sql)、[internal/conv/relay.go:239-246](../internal/conv/relay.go)。
- **验收标准**:
  - [ ] 补齐 `LoadUnsentOutboxByConv` 的 `Seq` 映射(或删除该死代码路径并补注释说明);
  - [ ] `MarkOutboxFailed` 加 `sent_ts = 0` 并检查 RowsAffected;
  - [ ] 暴露 `outbox_pending`、`outbox_attempts`、`outbox_duplicate_produce` 指标(与 OB-02 协调);
  - [ ] 可选:`FOR UPDATE SKIP LOCKED` 或按 id 哈希分片,降低重复 produce。
- **文件范围**:`internal/conv/store.go`、`internal/conv/queries/outbox.sql`、`internal/conv/relay.go`。
- **依赖**:CV-01。
- **预估**:0.5 人日。

### CV-03 [P2] 成员缓存与分区代次绑定(rebalance 清理)

- **背景**:缓存失效依赖「一个 conv 只被一个进程持有」,但 kgo 客户端未注册 `OnPartitionsRevoked/Assigned`;分区迁走再迁回时旧实例仍持旧成员表(≤TTL 30s),窗口内可能推给已退群的人(注释自己定义为信息泄露)。**复核修正**:`putLocked` 覆盖旧 LRU 节点的竞态要求「并发调用 + 单次查库 ≥ TTL(30s)」,当前 pusher 单 goroutine 消费、缓存无其他调用方,生产不可达;仅作防御性清理。
- **证据**:[internal/conv/membercache.go:11-30,194-216](../internal/conv/membercache.go)、[internal/pusher/consumer.go:52-66](../internal/pusher/consumer.go)。
- **验收标准**:
  - [ ] pusher 注册 rebalance 回调:revoked 清空缓存 / 或缓存条目记录分区代次,回迁后不命中旧代次;
  - [ ] `putLocked` 覆盖前先 `removeLocked` 旧条目(防御性),并补单测;
  - [ ] 单测:模拟 rebalance 后旧数据不命中。
- **文件范围**:`internal/conv/membercache.go`、`internal/pusher/consumer.go`。
- **依赖**:无。
- **预估**:0.5 人日。

### CV-04 [P2] relay 检查 `res.Invalid`(防御性,当前不可达)(复核新增)

- **背景**:`deliverOne` 只检查 `err`,不检查 `res.Invalid`;若 sequencer 判畸形(返回 `Invalid=true, Seq=0`),代码仍 `MarkOutboxSent(seq=0)`,事件静默丢弃。**复核修正**:relay 自产记录的 Conv/Sender/Cmid 恒非空,而 sequencer 只在这三项为空时回 Invalid,该路径**当前不可达**,属防御性缺口;补检查成本低,可防止未来字段放宽后静默丢事件。
- **证据**:[internal/conv/relay.go:228-277](../internal/conv/relay.go)、[internal/ingress/ingress.go:224](../internal/ingress/ingress.go)(`Invalid: r.Status != 0`)、[internal/sequencer/worker.go:403-408](../internal/sequencer/worker.go)(只在三字段为空时回 Invalid)。
- **验收标准**:
  - [ ] `res.Invalid` 按永久失败处理(fail + continue),绝不以 seq=0 标记 sent;
  - [ ] 单测:Invalid 事件不被标记 sent。
- **文件范围**:`internal/conv/relay.go`。
- **依赖**:与 CV-01 同文件。
- **预估**:0.5 人日。

---

## sequencer(定序)

### SQ-01 [P1] stop() 恢复被暂停分区(pause 状态跨 rebalance 残留)

- **背景**:`dispatch` 在队列 3/4 时暂停分区;`stop()` 摘 handle + cancel + 等 done,但从不 `ResumeFetchPartitions`;`resumeLoop` 只遍历 `r.hs`。franz-go 的 paused 集合挂在 consumer 上、assign/revoke 不清除,分区迁回后不再 fetch —— 无批次、无错误、无 fatal,静默停摆。**复核补充**:未开 `BlockRebalanceOnPoll`,revoke 可与 poll 并发,`dispatch` 可能在 `stop()` 摘 handle 后才 Pause,触发面比原描述更宽。
- **证据**:[internal/sequencer/adapter/kafkarun/runner.go:450-473](../internal/sequencer/adapter/kafkarun/runner.go)、[runner.go:381-400](../internal/sequencer/adapter/kafkarun/runner.go);kgo v1.22.3 `consumer.go:766-787`(*"Paused partitions persist until resumed"*)、`consumer.go:240-241/422-423/753-829`(paused 只在 init/Pause/Resume 修改,`consumer_group.go` 不触碰)、`source.go:843`(跳过 paused 分区 fetch)、`source.go:562-640`(poll 剥离)。
- **验收标准**:
  - [ ] `stop()` 对停掉的每个分区无条件 `ResumeFetchPartitions`(幂等);或把 pause 状态提升到 Runner,重建 worker 时复位;
  - [ ] 集成/单元测试:构造「暂停后 revoke → 重新 assign」路径,断言该分区重新收到批次;
  - [ ] 指标:`sequencer_paused_partitions` 或日志可观察暂停状态。
- **文件范围**:`internal/sequencer/adapter/kafkarun/runner.go`。
- **依赖**:无(优先级最高)。
- **预估**:0.5 人日。

### SQ-02 [P1] 待持久化状态硬上限 + 背压

- **背景**:`dedupNew`/`eventNew`/`dirty` 只增不减;快照失败回灌,`evictConvs` 只淘汰干净会话。**复核补充**:触发条件是「Kafka 读正常、PG 快照写入持续失败」(PG 整体不可用时消费也会停,反而不会增长);10 万 msg/s × 10 分钟约 1.9GB,单进程 OOM,且 OOM 重启后重放窗口更大。
- **证据**:[internal/sequencer/worker.go:456-460,619-620,665-688](../internal/sequencer/worker.go)。
- **验收标准**:
  - [ ] `dedupNew`/`eventNew`/脏会话数达到上限时,停止消费/返回错误(把背压传回 Kafka),而不是继续增长;
  - [ ] 上限可配置,默认值与 `MaxConvs`/内存预算一致并在启动日志说明;
  - [ ] 单测:模拟快照持续失败,断言内存结构有界且最终进入暂停/报错路径。
- **文件范围**:`internal/sequencer/worker.go`、`internal/sequencer/types.go`。
- **依赖**:无。
- **预估**:1 人日。

### SQ-03 [P2] dispatch 队列按字节限流(复核改写:原「单 poll 拖停」结论撤回)

- **背景**:**原结论(单 poll goroutine 被慢分区拖停 64 分区)经复核不成立**:队列 256、暂停阈值 3/4,最多排到 193 就会 `PauseFetchPartitions`;franz-go 对 paused 分区既不发起新 fetch(`source.go:843`),也会在 `PollFetches` 时剥离已缓冲数据(`source.go:562-640`),所以 `in <- batch` 永远等不到 channel 满。真实的相关问题是**按批不按字节限流**:`queue_batches=256 × 4MiB` 是每分区约 1GiB 的理论内存上界(README 已列量级),应改为可配置的字节上限。
- **证据**:[internal/sequencer/adapter/kafkarun/runner.go:450-473](../internal/sequencer/adapter/kafkarun/runner.go)、[internal/sequencer/worker.go:175](../internal/sequencer/worker.go)(`make(chan []RawRecord, cfg.QueueBatches)`)、kgo `source.go:787-846,562-640`、`consumer_test.go` 的 `TestPauseIssue489`。
- **验收标准**:
  - [ ] dispatch/队列增加字节上限(或按字节反压),`queue_batches × 4MiB × 分区数` 的理论内存上界可配置并在启动日志说明;
  - [ ] 单批大小有上限(与 `max.partition.fetch.bytes` 对齐);
  - [ ] 压测/单测:大量小批次与少量大批次下内存占用有界。
- **文件范围**:`internal/sequencer/adapter/kafkarun/runner.go`、`internal/sequencer/worker.go`、`internal/wire/config.go`。
- **依赖**:与 SQ-05 同文件。
- **预估**:0.5 人日。

### SQ-04 [P2] 只读查询失败降级 + Claim 去重窗口懒加载

- **背景**:① `LoadConvSeq`/`loadDedup` 一次瞬时失败就 `fatal` 整个进程(64 分区重启),应降级为有限重试/暂停本分区;`loadDedup` 的 ctx 取消也被当 fatal(revoke/Close 竞态可致重启)。② **复核修正**:重载发生在**新 worker 启动**(`worker.go:219→266-290`)而非 Claim 调用内,保留分区跨 rebalance 不重载;3000 万条/2–3GB 是 README 已列的稳态设计内存,不是 reload 额外开销,真正成本是启动/rebalance 的 960MB 读回。
- **证据**:[internal/sequencer/worker.go:218-221,266-290,360-366](../internal/sequencer/worker.go)、[runner.go:364-366](../internal/sequencer/adapter/kafkarun/runner.go)。
- **验收标准**:
  - [ ] 只读查询失败不再直接 fatal,而是有限退避重试 / 暂停本分区(与「快照失败可重试」对齐);ctx 取消走容错退出;
  - [ ] 去重窗口按需加载(二分/懒加载),启动/rebalance 内存与 RTT 有界(不得破坏 `DedupWindow≥2×DeliveryTimeout` 正确性下界);
  - [ ] 单测:LoadConvSeq 失败一次后恢复,进程不退出。
- **文件范围**:`internal/sequencer/worker.go`、`internal/sequencer/adapter/pgstore/`。
- **依赖**:无。
- **预估**:1 人日。

### SQ-05 [P2] onAssigned/handle/claim 生命周期加固(防御性)

- **背景**:`onAssigned` 无条件覆盖 `r.hs[p]`,旧 worker ctx 从未 cancel。**复核修正**:kgo 三个回调互相串行,`onAssigned` 只收 diff 新增分区,revoke/lost 必在再次 assign 前完成,「已有 handle 时再 assign」不可达,goroutine 泄漏与 `ErrFenced` **无静态可达路径**;补防御成本低,可防止未来 kgo 语义变化。
- **证据**:[internal/sequencer/adapter/kafkarun/runner.go:320-369](../internal/sequencer/adapter/kafkarun/runner.go)。
- **验收标准**:
  - [ ] `onAssigned` 发现已有 handle 先 stop 再建,保证每个分区最多一个 worker;
  - [ ] session 结束(含空 lost/revoked)清空未绑定 handle 的 claim;
  - [ ] 单测/集成:模拟「assign→session 失败→再 assign」,断言无 goroutine 泄漏、无 ErrFenced。
- **文件范围**:`internal/sequencer/adapter/kafkarun/runner.go`。
- **依赖**:与 SQ-03 同文件。
- **预估**:0.5 人日。

### SQ-06 [P2] 指标累加器、fencing 告警、超时预算与全局 prune 拆分

- **背景**:① `Stats()` 只聚合在线 worker,`_total` 计数器在 rebalance 后回退,Prometheus `rate/increase` 丢数据、告警漏报;② 静态成员被 fencing 时只走 `onLost`,进程静默 0 分区空转,liveness 仍通过;③ **复核修正**:revoke 回调期间心跳独立继续,约束时长的是 `RebalanceTimeout`(默认 60s)而非 session_timeout;`persist>shutdown` 的后果有限(最终快照本就 best-effort),但 `stop()` 串行等最终快照最坏 N×10s,可能超 RebalanceTimeout;④ 每个快照都执行全局 `PruneEventDedup`,机制属实,但稳态下多为空范围删除,代价小于「争用行锁」的表述。
- **证据**:[internal/sequencer/adapter/kafkarun/runner.go:375-377,509-525](../internal/sequencer/adapter/kafkarun/runner.go)、[internal/wire/seqrun/metrics.go](../internal/wire/seqrun/metrics.go)、[internal/sequencer/worker.go:21-23,553](../internal/sequencer/worker.go)、[internal/sequencer/adapter/pgstore/store.go:221-227](../internal/sequencer/adapter/pgstore/store.go)。
- **验收标准**:
  - [ ] 进程级累加器:worker 退出时并入计数,`*_total` 只增不减;
  - [ ] 持续 0 分区 / FENCED_INSTANCE_ID 接入 OnFatal 或健康检查;
  - [ ] 超时关系 `persist_timeout ≤ shutdown_timeout < rebalance_timeout` 有启动校验或注释约束;`stop()` 的最终快照等待并发化(与 `Close()` 对齐);
  - [ ] 全局 prune 改为单实例/采样执行,或按分区错开。
- **文件范围**:`internal/sequencer/worker.go`、`internal/sequencer/adapter/kafkarun/runner.go`、`internal/sequencer/adapter/pgstore/store.go`、`internal/wire/seqrun/`。
- **依赖**:无。
- **预估**:1 人日。

---

## pusher(下行推送)

### PU-01 [P1] push 阶段预算 + PollRecords 限批(复核修正 franz-go 论证)

- **背景**:`deliverWithBudget` 只对路由错误计时;`pushAll` 对每个网关同步等待 `PushTimeout`(3s)且失败只计数。一个 fetch 数百条、某网关黑洞时,实例可数分钟不 `PollFetches`,期间不提交 offset、不消费后续批次。**复核修正**:franz-go 没有 `max.poll.interval`,也**不会因长时间不 poll 把成员踢出组**(组管理与心跳独立 goroutine);`RebalanceTimeout`(默认 60s)只约束 rebalance 期间重新加入,只有启用 `BlockRebalanceOnPoll` 才会变成「处理慢被踢」(linkx 未启用)。真实后果是处理/提交停滞 + 其他原因触发 rebalance 时未提交批被重读、整批重推。
- **证据**:[internal/pusher/consumer.go:133-161](../internal/pusher/consumer.go)、[internal/pusher/pusher.go:512-538](../internal/pusher/pusher.go)、[internal/pusher/consumer.go:64-65](../internal/pusher/consumer.go)(注释仍以 max.poll.interval 为依据)。
- **验收标准**:
  - [ ] push 阶段有总时间预算(超预算放弃本批并提交,与 RetryBudget 分离);
  - [ ] 用 `PollRecords` 限制单批 + 按字节限流;修正注释与 README 中 max.poll.interval 的错误依据(`RebalanceTimeout` 可按需显式设置,但不是本问题的安全边界);
  - [ ] 指标:`pusher_poll_stall_seconds`、单批处理时长、放弃量;
  - [ ] 单测:慢网关下批处理时长有界。
- **文件范围**:`internal/pusher/consumer.go`、`internal/pusher/pusher.go`。
- **依赖**:与 ST-01 共享方案(同一类「消费者 poll 预算」问题)。
- **预估**:1 人日。

### PU-02 [P2] 批内部分失败只重试剩余子批

- **背景**:一个 fetch 含多个 conv 时,前面的 conv 已成功推送,后面任一路由失败即整批重试;每次重试把前面的 conv 再推一遍(2m 预算/退避约 20 次)。注释「Deliver 返回 error 意味着一条都没推」只在单条路径成立。
- **证据**:[internal/pusher/consumer.go:163-214](../internal/pusher/consumer.go)。
- **验收标准**:
  - [ ] 记录批内已完成位置,只重试剩余子批;
  - [ ] 指标/日志能区分「重复推送」与「失败」;
  - [ ] 单测:后半批失败时前半批不被重推。
- **文件范围**:`internal/pusher/consumer.go`、`internal/pusher/pusher.go`。
- **依赖**:PU-01(同文件)。
- **预估**:1 人日。

### PU-03 [P2] 离线触达批量发布 / 日志采样 + 成员缓存文档

- **背景**:每个离线 uid 一次 `proto.Marshal`+NATS Publish,全部发生在单 goroutine 消费热路径;发布失败逐条 Warn 无采样。万人群 90% 离线 ≈ 9000 事件/条消息。另外 README 仍写「pusher 不缓存成员列表」,与默认开启缓存不符。
- **证据**:[internal/pusher/offline.go:60-69,133-158](../internal/pusher/offline.go)、[README.md](../README.md) 已知限制。
- **验收标准**:
  - [ ] 离线事件按批发布(或复用缓冲),失败日志采样;
  - [ ] README 更新成员缓存现状与失效模型。
- **文件范围**:`internal/pusher/offline.go`、`README.md`。
- **依赖**:无。
- **预估**:0.5 人日。

---

## store(落库消费者)

### ST-01 [P2] 毒消息识别与死信,避免无限重试停摆

- **背景**:只跳过 `seqmsg.Parse` 失败;parse 成功但被 PG 永久拒绝(约束、行大小等)时,`insertWithRetry` 无限重试整批,该实例所有已分配分区永久堵死,无死信/告警区分。**复核确认**:重试期间停止 poll 但心跳独立,不会被踢组,进程重启前一直停摆。
- **证据**:[internal/store/consumer.go:146-169](../internal/store/consumer.go)、[internal/store/store.go:104-110](../internal/store/store.go)。
- **验收标准**:
  - [ ] 区分可重试(PG 不可用/超时)与永久错误(约束/数据异常);永久错误按记录跳过并计入 Dead/死信;
  - [ ] 指标:`store_insert_permanent_errors_total` + 告警;
  - [ ] 单测:一条毒消息不阻塞其余记录。
- **文件范围**:`internal/store/consumer.go`、`internal/store/store.go`。
- **依赖**:与 PU-01 共享「消费者预算」设计讨论。
- **预估**:1 人日。

---

## archive(归档 / 导出 / GC)

### AR-01 [P1] loadMonth 流式/分块 + 单对象上限

- **背景**:`loadMonth` 无 LIMIT 全量读 `[]Message`,再全量 JSONL 进 `bytes.Buffer`、再 zstd 压一遍,数据同时在堆上。**复核修正**:峰值约 2.5–3GB(「三份数据」的表述不精确,但 OOM 结论成立);≥1 msg/s 的会话一个月约 260 万行,body 500B 即 1.3GB → OOM,会连同进程 export/GC 一起被带走。
- **证据**:[internal/archive/writer.go:281-298](../internal/archive/writer.go)、[writer.go:199-236](../internal/archive/writer.go)。
- **验收标准**:
  - [ ] 按 seq 分块流式压缩 + multipart/分段 Put,或单对象设行数/字节上限并拆多对象;
  - [ ] 峰值内存与单对象大小有硬上限且可配置;
  - [ ] 单测(可用小阈值):超大 conv-month 不触发全量内存。
- **文件范围**:`internal/archive/writer.go`、`internal/archive/blob.go`。
- **依赖**:无(优先级最高)。
- **预估**:2 人日。

### AR-02 [P1] sealedMonths 改为 oldest-first + 归档水位持久化

- **背景**:`sealedMonths` 从「最新可封存月」往回最多取 3 个月;归档停摆或晚启用超过 3 个月后,更老的月份永远不会被选中(热表 MIN(ts) 不前进,更老月份永久漏归档),90 天热窗口契约失效,只能人工处理。
- **证据**:[internal/archive/writer.go:94-118](../internal/archive/writer.go)。
- **验收标准**:
  - [ ] 从最老封存月向后取,或用持久化水位记录「已归档到哪个月」;
  - [ ] 单测:模拟停摆 6 个月后恢复,断言所有可封存月份最终都被处理;
  - [ ] 指标:`archive_pending_months`。
- **文件范围**:`internal/archive/writer.go`、`internal/archive/tasks.go`、`migrations/`(若加水位列)。
- **依赖**:AR-01(同文件)。
- **预估**:1 人日。

### AR-03 [P2] 导出租约续租 + 任务去重唯一约束/配额

- **背景**:导出任务 5 分钟租约无心跳,大对象/慢 S3 可超时,被另一实例重复抢跑并互相覆盖 token;`findRecent` 查询后 INSERT 是 TOCTOU,表无唯一约束,换参数可绕过去重;无 per-uid 配额。**复核修正**:重复抢跑不是 claim 并发竞态(`FOR UPDATE SKIP LOCKED` 已防),是租约过期后的重复计算;两实例写同一 `ExportKey(conv,taskID)`,内容确定、无数据损坏,代价是重复计算与 token 覆盖。
- **证据**:[internal/archive/exporter.go:119-153](../internal/archive/exporter.go)、[internal/archive/tasks.go:46-49,119-157](../internal/archive/tasks.go)、[migrations/0008_cold.sql](../migrations/0008_cold.sql)。
- **验收标准**:
  - [ ] 任务执行期续租,或租约与任务 deadline 绑定;
  - [ ] 去重键加唯一索引(冲突回查),per-uid 任务配额;
  - [ ] 单测:并发创建同任务只产生一条。
- **文件范围**:`internal/archive/exporter.go`、`internal/archive/tasks.go`、`migrations/`。
- **依赖**:无。
- **预估**:1 人日。

### AR-04 [P2] GC 悬空对象扫描游标 + 并发 HEAD;listConvs EXPLAIN

- **背景**:`sweepDangling` 每轮全量遍历 `conv_msg_cold_index`,逐行串行 S3 HEAD、无持久化游标;两实例同时跑翻倍。**复核修正**:「索引行到百万级时一轮无法完成」量级偏高——按内网 HEAD RTT 2–5ms,100 万行约 33 分钟–1.4 小时,24h 周期内可完成;千万级才明显逼近/超周期。`listConvs` 每页 SQL 都重扫同一 ts 范围(静态可见),实际 EXPLAIN 仍需 PG。
- **证据**:[internal/archive/gc.go:358-424](../internal/archive/gc.go)、[internal/archive/writer.go](../internal/archive/writer.go)。
- **验收标准**:
  - [ ] 分页游标落库 + 有限并发 HEAD(带背压);
  - [ ] `listConvs` 在千万级样本上 EXPLAIN,确认无重复扫描当月;
  - [ ] 单测/压测:百万索引行一轮可完成。
- **文件范围**:`internal/archive/gc.go`、`internal/archive/writer.go`。
- **依赖**:无。
- **预估**:1.5 人日。

---

## media(媒体服务)

### MD-01 [P2] 下载 Range/206、复用 Stat、5xx 与 404 区分

- **背景**:下载忽略 `Range`(永远 200 全量、无 `Accept-Ranges`),视频拖动/断点续传退化;每次下载 3 次 S3 往返(显式 `Stat` + `blob.Get` 内部再 `Stat` + GET);`Stat` 任何错误都映射成 404,存储故障表现为「文件不存在」。**复核补充**:`serveGet` 把 60s ctx 套在整个传输上,20MB@500KB/s 已临界,更慢时响应中途截断(只打 Warn)。
- **证据**:[internal/media/media.go:290-338](../internal/media/media.go)、[internal/archive/blob.go:127-136](../internal/archive/blob.go)。
- **验收标准**:
  - [ ] 透传 Range 并返回 206/`Accept-Ranges`;非法 Range 返回 416;
  - [ ] 复用 Stat 结果/在 blob 层暴露「带大小的 Get」;非 NotFound 错误返回 5xx;
  - [ ] 传输时限与请求 ctx 解耦或按剩余字节计算;
  - [ ] 单测:分段下载内容正确、S3 故障不再 404。
- **文件范围**:`internal/media/media.go`、`internal/archive/blob.go`。
- **依赖**:无。
- **预估**:1 人日。

---

## presence(在线状态)

### PR-01 [P2] 注册原子性(HSET+HEXPIRE)

- **背景**:`Register` 用 DoMulti 管道发 HSET+HEXPIRE,非事务;若只执行了 HSET 而 HEXPIRE 未执行且进程死亡,会留下无 TTL 的 field,续期只在本进程存活时补,进程消失后永不补 —— 推翻「TTL 是崩溃兜底」的设计前提。**复核修正**:DoMulti 同批发送,只有「部分写入/连接中途断开」的窄窗口可触发,但非原子本身成立。
- **证据**:[internal/presence/presence.go:12-14,219-233](../internal/presence/presence.go)。
- **验收标准**:
  - [ ] 用 Lua/MULTI 原子写,或 Register 后校验 TTL 并在异常时补偿;
  - [ ] 单测(mock):两命令之间失败不产生无 TTL 字段。
- **文件范围**:`internal/presence/presence.go`。
- **依赖**:无。
- **预估**:0.5 人日。

### PR-02 [P2] 注销批量合并 + HEXPIRE 错误分类

- **背景**:① 每连接 `OnClose` 同步一次 HDEL,断连风暴/关停时 N 条连接各打一次 Redis;② `Check` 把任何 HEXPIRE 错误(含 ACL/超时)都包装成 `ErrFieldTTLUnsupported`,权限配错误诊为版本不支持。**复核修正**:「拖住 15s shutdown 预算」夸大(rueidis 自动 pipeline + 并发 OnClose + 300ms opTimeout);但错误误分类后果更重——`setupPresence` 对它 fail-closed,网关直接拒绝启动。另:`ttls[0] < 0` 把 HEXPIRE 返回 `-2`(field 不存在)也判成版本不支持。
- **证据**:[internal/presence/presence.go:190-197,240-249](../internal/presence/presence.go)、[internal/gateway/handler.go:238-249](../internal/gateway/handler.go)。
- **验收标准**:
  - [ ] 注销进本地账本队列,批量/合并 HDEL(或按 uid 合并);
  - [ ] 仅对「unknown command」判定版本不支持,其余错误按暂时故障处理;`-2` 不应判成版本不支持;
  - [ ] 单测:关停期间 1000 条连接注销只产生有界 Redis 往返。
- **文件范围**:`internal/presence/presence.go`、`internal/gateway/handler.go`。
- **依赖**:与 PR-01 同文件。
- **预估**:0.5 人日。

---

## read / history(读路径)

### RD-01 [P1] ListDialogs 成员计数索引/冗余列 + LIMIT

- **背景**:`ListDialogs` 每个会话执行一次 `count(*)` 相关子查询;`conv_member` 的索引对 `count(*) WHERE conv_id=? AND state=1` 都需逐成员回表(PK(conv_id,uid) 不含 state;`(conv_id) WHERE role=2 AND state=1` 的部分唯一索引谓词限制为每群一行,无法服务 count);且列表无 LIMIT。50 个万人群约 50 万次回表。
- **证据**:[internal/read/queries/read.sql:60-81](../internal/read/queries/read.sql)、[migrations/0003_conv.sql:48-67](../migrations/0003_conv.sql)。
- **验收标准**:
  - [ ] 新增 `(conv_id) WHERE state=1` 部分索引,或在同一事务维护 `conv.member_count`;
  - [ ] 列表分页(LIMIT/游标);
  - [ ] EXPLAIN 证明 count 走 index-only scan;基准:50 个万人群 < 50ms。
- **文件范围**:`internal/read/service.go`、`internal/read/queries/read.sql`、`migrations/`、`internal/read/readgen/`。
- **依赖**:无。
- **预估**:1 人日。

### RD-02 [P2] history 按字节预算分页 + gRPC 收发上限

- **背景**:`MaxLimit=200` 按平均 1KB 估算,但 body 可到约 64KB(帧上限含 protobuf 信封):200×64KB 约 12.5MiB,超过 gRPC 客户端默认 4MiB 接收上限,触发 `ResourceExhausted`;全仓未设 `MaxCallRecvMsgSize`。**复核补充**:`clipHistory` 在 gRPC 响应收完之后才裁帧,帧预算不能替代 gRPC 大小上限。
- **证据**:[internal/history/service.go:24-32,137-144](../internal/history/service.go)、[internal/gateway/handler.go:477-486](../internal/gateway/handler.go);gRPC v1.84.0 默认 `defaultClientMaxReceiveMessageSize = 4MiB`。
- **验收标准**:
  - [ ] history 分页按字节预算(超预算提前截断),不再只看条数;
  - [ ] 各 gRPC server/client 显式设置收发上限(或统一走 obs/wire 的默认值);
  - [ ] 单测:大 body + 大 limit 不触发 ResourceExhausted。
- **文件范围**:`internal/history/service.go`、`internal/gateway/handler.go`、`internal/app` 或 `internal/wire`(gRPC 选项)。
- **依赖**:无。
- **预估**:1 人日。

### RD-03 [P2] 下载时限/续传 + 导出流式

- **背景**:下载的 30s ctx 覆盖 `io.Copy`,慢移动网下 MB 级 gzip 会被截断且不可续传;**复核修正**:截断程度取决于带宽(「必被截断」不准确);导出端整包 gzip 缓冲在 `bytes.Buffer`、消息整段收集在 `acc`,峰值≈导出体积(MaxMsgs 上限 5000,单条 body 无服务端上限,受帧/gRPC 上限约束)。
- **证据**:[internal/history/download.go:100,153](../internal/history/download.go)、[internal/archive/exporter.go:180-193](../internal/archive/exporter.go)、[internal/wire/entry.go:298-299](../internal/wire/entry.go)(有意不设 WriteTimeout,上限由请求 ctx 控制)。
- **验收标准**:
  - [ ] 下载放宽/去掉总时限,或支持 Range 续传;
  - [ ] 导出流式写对象存储,单任务字节上限;
  - [ ] 单测:大导出不产生全量内存峰值(可用小阈值断言)。
- **文件范围**:`internal/history/download.go`、`internal/archive/exporter.go`。
- **依赖**:与 AR-01 相关。
- **预估**:1 人日。

---

## clients(内部 gRPC 客户端)

### CL-01 [P2] 契约下沉,消除 client 反向 import

- **背景**:client 包反向 import 服务端包拿接口/错误类型;`media` 二进制经 authclient 链入 11 个 gwx 包(复核实测 `go list -deps` 精确 11 个,全部经 `authclient → internal/gateway → gwx` 链入)。依赖图倒挂、二进制膨胀、改服务端契约牵动 client。
- **证据**:[internal/clients/authclient/client.go](../internal/clients/authclient/client.go)(import `internal/gateway`)、[internal/clients/pushclient/client.go](../internal/clients/pushclient/client.go)、[internal/deliver/deliver.go](../internal/deliver/deliver.go)(已示范中立契约包)。
- **验收标准**:
  - [ ] `Authenticator`/`ErrAuthFailed`、`pusher.Client` 等契约下沉到中立包;
  - [ ] `go list -deps ./cmd/media` 不再包含 gwx;
  - [ ] 现有测试全绿,无行为变更。
- **文件范围**:`internal/clients/*`、`internal/deliver/`、`internal/gateway/`(仅移动接口)、`internal/pusher/`(仅移动接口)。
- **依赖**:与 PL-03 相关(mTLS 改造时统一处理)。
- **预估**:1.5 人日。

### CL-02 [P2] authclient 熔断/负缓存/日志采样

- **背景**:上游故障时每个 stale 命中都先回源等满 500ms(拒连时 gRPC fail-fast,仅上游挂起时成立),无熔断/冷却,每条打 Warn;失败不留缓存;无效 token 由单连接可反复重试(sem 只限并发不限速率),重连风暴下认证吞吐被钉在约 512/s(「每次占满 500ms」的上限估计)。**复核补充**:singleflight 已存在(文档未提),是部分缓解;Hit/Miss/Stale 计数器已存在但只在进程退出打一条 Info 日志,未接 Prometheus。
- **证据**:[internal/clients/authclient/client.go:187-215,235-263](../internal/clients/authclient/client.go)、[internal/gateway/handler.go:316-324](../internal/gateway/handler.go)。
- **验收标准**:
  - [ ] 失败桶/熔断:上游持续失败时直接走 stale,不再逐次等 500ms;
  - [ ] 确定性拒绝加短 TTL 负缓存(注意 token 吊销语义)或按连接重试预算;
  - [ ] 日志采样;指标:认证成功率/回源率/熔断状态(把已有计数器接上 Prometheus)。
- **文件范围**:`internal/clients/authclient/client.go`。
- **依赖**:无。
- **预估**:1 人日。

---

## admin(管理后台)

### AD-01 [P2] 消息检索的 sender/kind 过滤无索引(复核新增)

- **背景**:`SearchMessages` 允许 sender-only / kind-only 过滤,但 `conv_msg` 只有 PK(conv_id,seq) 与 `(ts,conv_id,seq)` 索引;无 conv、无 ts 边界时这类查询要扫 64 个分区全表并排序。
- **证据**:[internal/admin/store.go:85-150](../internal/admin/store.go)、[migrations/0007_msg_partition.sql:60](../migrations/0007_msg_partition.sql)。
- **验收标准**:
  - [ ] 服务层强制 ts 边界(如默认近 7 天)或新增 `(sender, ts)` / `(kind, ts)` 索引(按查询模式选);
  - [ ] 单测/EXPLAIN:仅 sender 条件时不全表扫描。
- **文件范围**:`internal/admin/store.go`、`migrations/`。
- **依赖**:无。
- **预估**:0.5 人日。

---

## platform(工程 / 交付)

### PL-01 [P1] gwx 可复现构建(tag / 真实版本 / CI 锁 SHA)

- **背景**:`replace github.com/plsenp/gwx => ../gwx` + `v0.0.0-00010101000000` 伪版本;CI 检出兄弟仓库默认分支、不锁 ref;gwx 无 tag(复核实测 `git tag` 为空、HEAD `59333b6`)。干净 clone 不可构建,发版不可复现,gwx 任意提交会静默改变 linkx 行为。
- **证据**:[go.mod](../go.mod)、[.github/workflows/ci.yml:61-65](../.github/workflows/ci.yml)、[.github/workflows/e2e.yml:29-32](../.github/workflows/e2e.yml)。
- **验收标准**:
  - [ ] gwx 打 tag,go.mod 使用真实版本(或 CI 锁 SHA 并在注释说明);
  - [ ] 干净机器 clone linkx 后可构建(README 写清步骤);
  - [ ] release 流程记录 gwx 版本。
- **文件范围**:`go.mod`、`.github/workflows/ci.yml`、`.github/workflows/e2e.yml`、`README.md`。
- **依赖**:跨仓库(gwx)。
- **预估**:1 人日。

### PL-02 [P1] migrations 版本治理 + 空库全链迁移 CI

- **背景**:12 个手写 SQL(缺 0005,`0003_conv.sql:17-19` 有注释说明原因)、无 `schema_migrations`、无 runner;按 README 手工 `for f in migrations/*.sql | psql`;无空库全链迁移 CI(仅 `e2e/reset.sh:38` 全链执行);破坏性 DDL 无审计。**复核修正**:0007 不可重跑的原因不是「撞主键」,而是分区子表名已存在(实测 `relation "conv_msg_p00" already exists`,BEGIN 已回滚)。
- **证据**:[migrations/](../migrations/)、[README.md](../README.md)「跑起来」、[e2e/reset.sh:38](../e2e/reset.sh)。
- **验收标准**:
  - [ ] 引入迁移 runner 或最小版本表,记录已应用版本;已有迁移编号补齐(缺 0005 已说明原因,可在 runner 里显式标注);
  - [ ] PR CI 在干净 PG 上跑全链迁移 + 至少一次重复执行幂等校验;
  - [ ] 破坏性迁移有审计注释/评审清单。
- **文件范围**:`migrations/`、`e2e/reset.sh`、`.github/workflows/ci.yml`、`README.md`。
- **依赖**:无。
- **预估**:2 人日。

### PL-03 [P1] TLS 默认强制 + 服务间 mTLS 规划

- **背景**:网关不配 TLS 只 WARN 继续明文;服务间 gRPC 一律 `insecure`;media 无 TLS;caller 共享令牌明文过网。公网 token/消息可嗅探,内网横向移动即取得调用身份。
- **证据**:[cmd/gateway/main.go](../cmd/gateway/main.go)、[internal/clients/](../internal/clients/)、[cmd/media/main.go](../cmd/media/main.go)、[README.md](../README.md) 已知限制。
- **验收标准**:
  - [ ] 生产 profile 下缺 TLS 配置拒绝启动(开发可显式 opt-out);
  - [ ] 服务间 mTLS 分期方案写入 docs(证书分发/轮换);
  - [ ] media 只允许经 TLS 代理,或内置 TLS。
- **文件范围**:`cmd/gateway/main.go`、`cmd/media/main.go`、`internal/clients/*`、`internal/caller/`、`docs/`。
- **依赖**:与 CL-01 部分重叠。
- **预估**:2 人日。

### PL-04 [P1] 统一 cmd 进程骨架 + 修 archiver 退出码/-mode

- **背景**:`app.Group`/`NotifySignals` 只有 3/9 个 cmd 使用(core/ingress/sequencer);archiver 在 SIGTERM 时把 `ctx.Err()` 无过滤塞进 `fail`,正常关停 exit 1(**复核实测 15/15 退出 1**);`-mode=foo` 不校验,三个循环都不启动,静默退出 0(**实测退出 0 且无日志**);`-once -mode=foo` 会落 default 分支直接跑一轮归档。
- **证据**:[cmd/archiver/main.go:218-291](../cmd/archiver/main.go)、[internal/app/group.go](../internal/app/group.go)。
- **验收标准**:
  - [ ] 全部常驻进程使用统一骨架(`app.Run`/子系统注册表),shutdown 错误集中归一(`IsShutdownErr`);
  - [ ] archiver SIGTERM 退出码 0;`-mode` 非法值报错退出非 0(含 `-once` 路径);
  - [ ] 单测:所有 cmd 的关停路径退出码正确。
- **文件范围**:`cmd/*/main.go`、`internal/app/`、`internal/wire/`。
- **依赖**:无。
- **预估**:1.5 人日。

### PL-05 [P2] 配置默认值单一来源 + 跨进程一致性自检

- **背景**:pusher 调参默认值三处(含 `internal/pusher/pusher.go:69-84`)、消费组名三处、Redis 结构三份、archiver 另建 ObjectStore 结构;`gateway_addr` 只校验有端口、不校验与 `grpc_listen` 一致。改一处漏一处即形态 A/B 分叉。
- **证据**:[internal/wire/config.go](../internal/wire/config.go)、`cmd/core/main.go`、`cmd/pusher/main.go`、`cmd/store/main.go`、`cmd/archiver/main.go`。
- **验收标准**:
  - [ ] 各进程 settings + 默认值单一来源;
  - [ ] 启动自检:消费组互异、Redis prefix 一致、`gateway_addr` 与 `grpc_listen` 一致;
  - [ ] 单测:形态 A/B 配置生成同一组默认值。
- **文件范围**:`internal/wire/config.go`、`cmd/*/main.go`。
- **依赖**:PL-04。
- **预估**:1 人日。

### PL-06 [P2] wire.Entry 生命周期收敛

- **背景**:`wire.Entry` 同时是构造器、serve 门面(6 个 Serve/Close)与内部状态导出器。**复核修正**:关停顺序已由 `wire.ShutdownEntry` 单点实现(core/ingress 都调它,且有单测),「cmd 仍复刻关停顺序」不成立;真正重复的是 core/ingress 各自的 `g.Go` 子系统注册样板(core 7 个 vs ingress 4 个,4 项重叠)。
- **证据**:[internal/wire/entry.go:306-321,410-447](../internal/wire/entry.go)、`cmd/core/main.go`、`cmd/ingress/main.go`、[internal/wire/shutdown_test.go:39](../internal/wire/shutdown_test.go)。
- **验收标准**:
  - [ ] Entry 提供统一 `Run(ctx)/Shutdown()` 或返回子系统清单,消除重复的 `g.Go` 注册样板;
  - [ ] core/ingress 的子系统注册只有一份实现;
  - [ ] 现有 `ShutdownEntry` 单测保持通过。
- **文件范围**:`internal/wire/entry.go`、`cmd/core/main.go`、`cmd/ingress/main.go`。
- **依赖**:PL-04。
- **预估**:1 人日。

### PL-07 [P2] 逐跳超时预算 + 内存默认值上限校验

- **背景**:① 网关 5s、ingress Service 5s、等 seq 5s:外层不大于内层、无余量;**复核修正**:「内层最坏 15s」不成立——gateway→IngressService.Send 路径由 `Service.deliver` 的同一个 5s 包住 produce+等回复,15s 只出现在绕过 Service 的 relay 直调路径;真实问题是外层 5s == 内层 5s 没有余量。② sequencer 默认 `queue_batches=256×4MiB×64 ≈ 64GiB`、`max_convs=1<<20×64 ≈ 6GiB`,无进程级内存上限校验(仅启动日志)。
- **证据**:[cmd/gateway/main.go](../cmd/gateway/main.go)、[internal/wire/config.go](../internal/wire/config.go)、[internal/sequencer/adapter/kafkarun/runner.go:43-46](../internal/sequencer/adapter/kafkarun/runner.go)。
- **验收标准**:
  - [ ] 定义逐跳超时预算(outer > inner)并在配置注释/启动校验中固定关系;
  - [ ] 启动时按进程 RSS 预算校验队列/缓存默认值,或暴露总 buffer 上限;
  - [ ] 单测:非法超时关系拒绝启动。
- **文件范围**:`internal/wire/config.go`、`internal/gateway/`、`internal/ingress/`、`internal/sequencer/`。
- **依赖**:无。
- **预估**:0.5 人日。

---

## observability(可观测性)

### OB-01 [P2] 异步链路 traceparent 接线

- **背景**:trace 只到 gRPC 拦截器,业务代码零 span,Kafka/NATS 异步链路未接 `traceparent`(obs/carrier.go 原语已就绪)。跨进程排障只能 grep 日志,且日志拿不到 trace_id。
- **证据**:[internal/obs/](../internal/obs/)、[docs/observability.md](observability.md)。
- **验收标准**:
  - [ ] ingress→raw→sequencer→kafka-seq→store/pusher 全链路 traceparent 透传;
  - [ ] 网关 ws 连接建立/Send/历史查询等关键路径有 span;
  - [ ] 文档更新 trace 传播边界。
- **文件范围**:`internal/obs/`、`internal/ingress/`、`internal/sequencer/`、`internal/store/`、`internal/pusher/`、`internal/gateway/`、`internal/kafkawire/`。
- **依赖**:无。
- **预估**:2 人日。

### OB-02 [P2] consumer lag / outbox 积压指标

- **背景**:没有 Kafka consumer lag、outbox 积压指标,容量规划与告警缺依据。**复核修正**:「推送失败率无指标」不成立——`pusher_failed_total` / `pusher_dead_total` 已注册,失败率可由 failed/delivered 算出。
- **证据**:[internal/wire/metrics.go](../internal/wire/metrics.go)、[internal/store/](../internal/store/)、[internal/pusher/](../internal/pusher/)、[internal/conv/](../internal/conv/)、[docs/observability.md](observability.md)(已自认「还没埋」)。
- **验收标准**:
  - [ ] 三个消费组各自暴露 lag(分区级 + 汇总);
  - [ ] `outbox_pending`、`outbox_attempts`(与 CV-02 协调);
  - [ ] 告警规则文档同步。
- **文件范围**:`internal/wire/`、`internal/store/`、`internal/pusher/`、`internal/conv/`、`docs/observability.md`。
- **依赖**:与 CV-02 相关。
- **预估**:1 人日。

### OB-03 [P2] 日志采样 / NATS 连接名 / 指标语义修正

- **背景**:① ingress 自建 NATS 连接名写死 `linkx-gateway`,NATS 侧无法按进程归因;② gRPC 拦截器对每个非 Canceled 错误打 Warn,sequencer 宕机时每条 Send 一条 Warn 形成日志洪峰(对比 pusher 的 2 的幂采样);③ sequencer `_total` 计数器 rebalance 后会回退(与 SQ-06 同源)。
- **证据**:[internal/ingress/ingress.go:105](../internal/ingress/ingress.go)、[internal/obs/grpc.go:86-93](../internal/obs/grpc.go)、[internal/wire/seqrun/metrics.go](../internal/wire/seqrun/metrics.go)。
- **验收标准**:
  - [ ] NATS 连接名取进程名;
  - [ ] 失败日志按 code/方法限流或采样;
  - [ ] 指标语义与 SQ-06 统一。
- **文件范围**:`internal/ingress/ingress.go`、`internal/obs/grpc.go`、`internal/wire/seqrun/`。
- **依赖**:SQ-06。
- **预估**:0.5 人日。

---

## performance(基线)

### PF-01 [P2] 端到端压测基线(形态 A/B)

- **背景**:唯一 benchmark 是 proto 编解码(复核实测全仓 4 个,均在 `internal/gateway/protocol_bench_test.go`);README 的 QPS 数字没有可复现的压测入口,形态 A/B 切换前后也没有性能对比;§4.1 的量化结论无法在回归时自动验证。
- **验收标准**:
  - [ ] 提供可复现的压测脚本(基于 e2e 环境):上行吞吐/延迟、pusher 扇出(万人群/十万人群)、历史翻页;
  - [ ] 形态 A 与形态 B 各跑一轮,结果写入 docs;
  - [ ] 关键指标(如单连接吞吐、pusher 单实例吞吐)进 CI 或夜间任务告警。
- **文件范围**:`e2e/`、`Makefile`、`docs/`。
- **依赖**:需要中间件环境(compose 已具备)。
- **预估**:3 人日。

---

## docs(文档)

### DOC-01 [P2] 文档漂移修正(已知限制 / 版本号 / 模块表)

- **背景**:README 已知限制仍写「conv_msg 未分区/未归档、pusher 不缓存成员、ConvService 无鉴权」(均已实现);docs 适用版本停在 0012(已有 0013);HANDOVER 待办仍把 adminclient 标为未落地;e2e 已每日 CI 而文档说未进 CI(漂移还在 `ci.yml:8` 注释与 `e2e/README.md:13`)。**复核修正**:「`internal/bizevent` 仅 e2e 使用却标可用」偏主观——README 该行本身写「参考实现,供后续业务接入」,包内有 302 行测试。
- **证据**:[README.md](../README.md) 已知限制、[HANDOVER.md](../HANDOVER.md)、[docs/observability.md:4](observability.md)、[docs/seq.md:3](seq.md)、[.github/workflows/e2e.yml](../.github/workflows/e2e.yml)。
- **验收标准**:
  - [ ] 已知限制逐条核对代码并更新,已实现项移出;
  - [ ] 文档版本号/模块状态表纳入 CI 断言(目录存在性、migrations 编号一致性);
  - [ ] README 文档索引加入本 review 与 issue 清单(两份文档目前 untracked,需先提交)。
- **文件范围**:`README.md`、`HANDOVER.md`、`docs/*.md`(含本目录两份 review 文档的索引)。
- **依赖**:其他 issue 修完后收尾。
- **预估**:0.5 人日。

---

## 建议的批次划分(可直接作为迭代排期)

| 批次 | 内容 | 目标 |
|---|---|---|
| 批次 1(上线前) | GW-02、GW-03、GW-06、IN-01、IN-02、IN-04、CV-01、SQ-01、SQ-02、PU-01、AR-01、AR-02、RD-01、PL-01、PL-02、PL-03、PL-04 | 清掉全部 17 个 P1,可安全灰度 |
| 批次 2(近期) | CV-02、CV-03、CV-04、SQ-03、SQ-04、SQ-05、SQ-06、ST-01、AR-03、AR-04、MD-01、PR-01、PR-02、RD-02、RD-03、CL-01、CL-02、AD-01、OB-01、OB-02、OB-03、PL-05、PL-06、PL-07、GW-01 | 稳定性、可观测性、性能债 |
| 批次 3(中期) | PU-02、PU-03、GW-04、GW-05、IN-03、PF-01、DOC-01 | 容量规划与长期可维护性 |

---

## 复核修订记录(2026-11-30)

本清单于 2026-11-30 按独立复核结论修订(复核报告见 [docs/review-2026-11-verification.md](review-2026-11-verification.md);6 份模块级逐条证据在 `.tmp/review-verify/`,临时目录不入库)。要点:

1. **撤回**:SQ-03 原「单 poll goroutine 被慢分区拖停 64 分区」不成立(队列到 193 即 pause、franz-go 不再交付),改写为 P2「dispatch 队列按字节限流」。
2. **降级**:GW-01(P1→P2,「永久驻留」不成立)、CV-01① 拆出 CV-04(P2,当前不可达)、CV-02①(死代码)、CV-03②(不可达)、SQ-05(无可达路径)。
3. **新增**:GW-06(Redis 启动不可达拒启)、IN-04(SendAsService body 无上限,消息永久不可推送)、CV-04、AD-01。
4. **外部事实更正**:PU-01 的 franz-go 论证——没有 max.poll.interval,也不会因不 poll 被踢组;真实后果是处理/提交停滞 + rebalance 时未提交批被重读。
5. **严重度统一**:relay Invalid 三处矛盾统一为「①P2 防御性 / ②P1 可用性」;统计更新为 49 条(17 P1 / 32 P2,约 48 人日,其中 P1 约 19.5 人日);原文「P1 约 17.5 人日」的合计与明细不符,已按汇总表更正。
6. **因果修正**:PL-02 重跑失败机制(分区子表名冲突,非主键);AR-03 重复抢跑(租约过期,非 claim 竞态);PR-02「拖住 15s shutdown」夸大但错误分类后果更重;PL-06 关停顺序已单点实现;PL-07「内层最坏 15s」不成立;OB-02 推送失败指标已存在。
7. **文档一致性**:补齐原文漏拆的 Redis 不可达与 admin 索引;§6 修复顺序与批次表对齐;GW-04 的慢消费者问题补入主报告 §4.2 表。
