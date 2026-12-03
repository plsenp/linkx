---
id: start-product
title: 产品 / 管理
type: start
status: active
area: docs
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: architecture, plan-oa-phase2, plan-web-wasm
---

# 产品 / 管理

> 目标:知道现在能做什么、接下来做什么、为什么这么定。不读实现细节。

## 当前能力

- 长连接 IM:认证、发消息、推送、历史、撤回、已读、群管理、会话列表;
- 会话:群聊 + 隐式单聊;成员/角色/禁言/封禁/解散;
- 业务:bot、通话记录、卡片消息、卡片状态更新(2a);
- 客户端 SDK:Rust 内核 + C ABI + Dart/Flutter,Android 真机已联调;
- 存储:64 分区热表 + 90 天热窗口 + 对象存储冷归档(5 年);
- 运维:Prometheus 指标、OTel trace、每日 e2e。

## 接下来

| 计划 | 状态 |
|---|---|
| [OA 接入阶段二](../plans/2026-12-oa-phase2.md) | 2a 已实现;2b/2c 待实施 |
| [Web/WASM](../plans/2026-12-web-wasm.md) | 评估完成,未实施 |
| 群消息 1k/10k 扇出压测 | 待做 |
| 生产多 broker 验证 | 待做 |

## 决策记录

- [0001 重写定序器](../adr/0001-rewrite-sequencer.md)
- [0002 会话状态用 outbox](../adr/0002-conv-outbox.md)
- [0003 分区与冷归档 v3](../adr/0003-archive-v3.md)
- [0004 大群推送档 1](../adr/0004-push-tier1.md)

## 产品边界(明确的取舍)

- 单聊不落会话表;单聊列表由客户端维护;
- 群聊不做“已读人数”;
- 编辑不做,用“撤回 + 重发”替代;
- 群规模上限约 1 万,暂不做大群索引;
- 历史只保留热 90 天在线可读,更早走异步导出。
