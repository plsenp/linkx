---
id: architecture
title: 系统架构
type: overview
status: active
area: platform
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: message-lifecycle, gateway-protocol, sequencer-invariants, storage-schema
---

# 系统架构

> TL;DR:长连接网关 → 写入口(校验 + 写 raw)→ 定序(raw → kafka-seq)→
> 落库 / 推送 / 历史三条下游。所有模块只通过 Kafka、NATS、PG、Redis 协作。

## 数据流

```
客户端
  │  WS / 裸 TCP
  ▼
gateway ──gRPC──> core(形态 A)
   │
   ├─ ingress   校验(前置) + 写 raw(64 分区, key = conv_id)
   │     └─ 读 conv 状态:会话 / 成员 / 封禁
   ├─ conv      ConvService(状态写入)+ relay(outbox → raw)
   ├─ sequencer 去重 + 会话内 seq
   ├─ store     消费 kafka-seq,落进 conv_msg
   ├─ history   HistoryService:读 conv_msg,先校验成员
   ├─ read      已读位置 + 会话列表
   ├─ profile   用户资料只读投影
   └─ pusher    下行推送(kafka-seq 的读者,Redis 路由)
         │
   raw ──┴──> kafka-seq

gateway ──> Redis(online:<uid>):谁在线、在哪几个网关 → pusher 据此路由
```

## 两种部署形态

| | 形态 A(小规模) | 形态 B(大规模) |
|---|---|---|
| gateway | 独立进程 | 独立进程 |
| ingress / conv / sequencer / history / read / profile | 一个 `core` 进程 | 各自独立 |
| store 消费者 | core 里(`store.enabled`) | `cmd/store` |
| pusher | core 里(`pusher.enabled`) | `cmd/pusher` |
| 网关下游地址 | `core_addr` → core | `core_addr` → ingress |

**打包不减中间件**:形态 A 仍然需要 Kafka + PG + NATS + Redis。少的是进程数,
不是依赖;模块之间仍然走 Kafka 与 NATS,不做内存直连——否则 A 和 B 的行为会分叉。

入口服务(Ingress/Conv/History/Read/Profile/Admin)的装配只有一份,在
`internal/wire`;进程骨架在 `internal/app`。

## 模块边界

| 模块 | 职责 | 唯一写入方 |
|---|---|---|
| gateway | 长连接、认证、帧协议、下行扇出 | 不持有业务状态 |
| ingress | 发送校验 + 写 raw + 等 seq | raw topic |
| conv | 会话状态 + outbox relay | `conv.Store` |
| sequencer | 去重 + 会话内 seq | `conv_seq` / `seq_ckpt` / 去重表 |
| store | kafka-seq → `conv_msg` | `conv_msg`(archive 只搬移) |
| history | 历史分页 + 冷读导出 | 只读 |
| read | 已读位置 + 会话列表 | `conv_read` |
| profile | 用户资料投影 | `user_profile` |
| pusher | 收件人 → 在线 → 网关 RPC | 无持久状态 |
| archive | 冷归档 / 导出 / GC | 冷对象 + 索引表 |
| media | 媒体上传/下载 | 对象存储 |

## 不能碰的边界

- 数据流方向是单向的:gateway 不连 PG,pusher 不读 `conv_msg`;
- 会话状态只能由 `conv.Store` 写;别处直接 UPDATE 会让校验读到的状态和提交的
  状态不是同一份数据;
- sequencer 的输出只依赖 raw 记录;它不能在分配 seq 前查成员关系;
- 推送是尽力而为,可靠投递靠 `(conv, seq)` 持久化 + 客户端补拉。

## 相关

- [一条消息的一生](message-lifecycle.md)
- [定序不变量](../reference/sequencer/invariants.md)
- [存储 schema](../reference/storage/schema.md)
- [网关协议](../reference/gateway/protocol.md)
