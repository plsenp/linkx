---
id: glossary
title: 术语表
type: overview
status: active
area: platform
owners: shen
updated: 2026-12-04
review_after: 2027-06-01
related: architecture, message-lifecycle, messaging-kinds
---

# 术语表

| 词 | 含义 |
|---|---|
| conv | 会话 ID。群是 `g:<id>`,单聊是 `p:<uid>:<uid>`(`PairConvID` 生成时小的在前) |
| seq | **会话内**序号。跨会话比较没有意义 |
| cmid | `client_msg_id`,客户端生成的幂等键;重试用同一个 |
| raw | 入口 topic,`key = conv_id`,64 分区 |
| kafka-seq | 出口 topic,分区号与 raw 一一对应,记录头带 seq/ts/raw_off |
| kind | 消息种类。空 = 用户消息;流内 `conv_event` / `revoke` / `card_update`;`read` 只在 Push |
| actor / target | 事件的发起者 / 被操作者;`conv_msg.sender` 存 actor |
| 时间包络 | `max(本条 ts, 之前所有条目的 ts)`,单调不降,抵抗 broker 时钟回拨 |
| sid | gwx 的会话 ID,presence hash 的 field |
| 快照 | sequencer 把内存状态写成 PG 的一笔事务,同时推进检查点 |
| fence | epoch 不匹配导致快照被拒,僵尸实例的退出机制 |
| 帧预算 | 一帧最多能装多少 payload,默认 64KB |
| outbox | 会话状态变更的待投递事件表,与状态在同一个 PG 事务里提交 |
| presence | `online:<uid>` Redis hash,uid → 网关地址;旁路索引,不是门禁 |
| 冷读 | 90 天热窗口之外的历史,异步导出到对象存储后下载 |
| 死信 | outbox 超过重试上限 / store 永久错误;数据已缺失,必须人工处理 |
