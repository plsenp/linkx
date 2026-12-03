# linkx 文档索引

> 最后核对:2026-12-03,代码基线 HEAD `74519dd`。
> 代码是唯一事实源。文档与实现冲突时以代码为准,并在改代码的同一个 PR 里
> 修正文档;历史快照类文档例外(见文末)。

文档按「是否需要随代码更新」分三类。新增文档时先确定它属于哪一类,并在
文件开头写清状态、基线 commit(或日期)和维护责任。

## 1. 入口

| 文档 | 内容 |
|---|---|
| [`README.md`](../README.md) | 系统总览:架构、两种部署形态、协议、业务规则、已知限制 |
| [`HANDOVER.md`](../HANDOVER.md) | 总交接:一条消息的一生、八条易踩规则、运维手册、验证边界 |
| [`handover-2026-12.md`](handover-2026-12.md) | 最近一轮交接:review issue 修复、观测体系、压测与瓶颈结论 |

第一次接触项目按 `README → HANDOVER → handover-2026-12` 的顺序读。

## 2. 当前实现(随代码更新)

| 文档 | 内容 |
|---|---|
| [`seq.md`](seq.md) | 定序设计与不变量;动 sequencer 前必读 |
| [`sequencer-handover.md`](sequencer-handover.md) | 定序模块的心智模型、易踩点、运维手册 |
| [`observability.md`](observability.md) | 日志/指标/链路追踪:配置、指标清单、排查手册 |
| [`partitioning.md`](partitioning.md) | `conv_msg` 分区、冷归档、异步导出 |
| [`pushing.md`](pushing.md) | 大规模群推送策略;P1 已实施,档 2+ 暂缓 |
| [`business.md`](business.md) | 业务语义接入:撤回、已读、bot/通话记录、调用方鉴权 |
| [`kinds.md`](kinds.md) | `kind` 注册表:body 格式、写入方、客户端行为 |
| [`offline-push.md`](offline-push.md) | 与推送网关的离线触达契约 |
| [`sdk.md`](sdk.md) | SDK 设计 v2 与已实现范围 |
| [`client-completion.md`](client-completion.md) | 客户端能力完善记录(L1–L11) |
| [`style.md`](style.md) | 代码规范 |
| [`bench.md`](bench.md) | 端到端压测方法与 2026-12 基线(数字是环境快照) |

## 3. 设计 / 计划(未实施或部分实施)

| 文档 | 状态 |
|---|---|
| [`oa-integration.md`](oa-integration.md) | 2a(`UpdateCardState`)已实现;2b CardAction/webhook、2c SyncConvMembers 待实施 |
| [`web-wasm.md`](web-wasm.md) | P5 评估完成,wasm 壳与 JS 胶水未实施 |

这些文档描述「打算怎么做」,代码里没有对应实现时**不要**按文档当前行为理解。
实施完成后,把文档移入第 2 节并更新状态头。

## 4. 历史快照(不再随代码更新)

| 文档 | 基线 |
|---|---|
| [`review-2026-11.md`](review-2026-11.md) | `0a120fe`;一次性审查报告 |
| [`review-2026-11-issues.md`](review-2026-11-issues.md) | `0a120fe`;49 条 issue 已在 2026-12 全部处理(3 条部分完成) |
| [`review-2026-11-verification.md`](review-2026-11-verification.md) | `0a120fe`;对上述两份文档的复核 |

历史快照只做勘误(错别字、失效链接),不追代码。它们回答「当时为什么这么定」,
不回答「现在代码怎么跑」;当前状态看第 2 节与 `git log`。

## 5. 模块 README

| 文档 | 内容 |
|---|---|
| [`internal/gateway/README.md`](../internal/gateway/README.md) | 客户端协议:命令表、错误码、拉历史、下行推送 |
| [`internal/sequencer/README.md`](../internal/sequencer/README.md) | 13 条不变量与代码位置对照 |
| [`internal/media/README.md`](../internal/media/README.md) | 媒体上传/下载协议与鉴权 |
| [`proto/README.md`](../proto/README.md) | proto 目录、生成方式与兼容规则 |
| [`e2e/README.md`](../e2e/README.md) | 端到端环境起法、套件与端口 |
| [`sdk/go/README.md`](../sdk/go/README.md) | Go 服务端 SDK |
| [`sdk/rust/README.md`](../sdk/rust/README.md) | Rust 客户端内核与绑定 |
| [`sdk/dart/README.md`](../sdk/dart/README.md) | Dart/Flutter 绑定 |

## 维护约定

1. **状态头**:每份长期文档开头写 `> 状态:`(当前实现 / 设计草案 / 历史快照)
   和适用基线(commit、迁移版本或日期)。
2. **同 PR 更新**:改配置键、默认值、端口、指标名、表结构、RPC、协议时,
   同一个 PR 更新对应文档与 `README` 的模块表/已知限制。
3. **一次性的东西不进长期文档**:审查报告、压测数字、issue 清单用完即冻结,
   在新文档里引用结论,不改写原文。
4. **CI 守门**:`make ci` 会检查 README 提到的 `internal/` 目录存在、
   `docs/seq.md`/`docs/observability.md` 的迁移版本号与 `migrations/` 最新
   编号一致。新增长期文档时,把它的迁移版本写进 CI 检查范围。
