---
id: messaging-kinds
title: kind 注册表
type: reference
status: active
area: messaging
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: messaging-business, gateway-commands, message-lifecycle
---

# kind 注册表

> TL;DR:`kind` 表达消息的**性质**,`body` 表达**内容**,两者正交。流内只有
> `""` / `conv_event` / `revoke` / `card_update` 四种;`read` 只出现在 Push 里,
> 不占 seq、不落库。新增 kind 必须同步本表与 `internal/deliver/deliver.go` 常量。

> 适用:所有写入或消费消息流的服务、SDK ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 流内 kind 占 seq、落 `conv_msg`、进历史与归档;客户端按 `kind` 分派 body 的
  protobuf 格式。
- `read` 只走 `Push.kind`,`Seq=0`,客户端不能把它当历史消息排序或合并。
- `revoke` 的 `SELF` / `MODERATION` 是同一性质下的属性,用 `Revoke.mode` 区分,
  不新开 kind。
- bot 消息与通话记录都不加 kind,它们是 `kind=""` 下不同的 `Content` 分支。
- 除空串外,所有 kind 必须在本表有一行,并在 `deliver` 包有常量。加一个 kind
  在 store / history / pusher / 归档全程透传,没有任何东西会拦住你加错。

## 细节与证据

### 流内 kind

占 seq、会落 `conv_msg`、进历史与归档:

| kind | body | 谁写 | 客户端做什么 |
|---|---|---|---|
| `""` | `linkx.msg.v1.Content` | 客户端经 `CMD_SEND`,或服务端经 `SendAsService` | 按 `Content` 的分支渲染 |
| `conv_event` | `linkx.conv.v1.ConvEvent` | relay(outbox),进程内 | 更新会话状态(成员、群名、禁言) |
| `revoke` | `linkx.msg.v1.Revoke` | ingress 的 `Revoke`(本人)或 `AdminRevoke`(后台) | 把 `target_seq` 那条标记为已撤回 |
| `card_update` | `linkx.msg.v1.CardUpdate` | ingress 的 `UpdateCardState`(业务系统调用) | 不渲染气泡;按 `target_seq` 找到卡片,`revision` 更大则就地更新 |

`kind=""` 的 `Content` 基础分支是 `text` / `image` / `file` / `audio` / `video` /
`location` / `card` / `call`;`custom{type,payload}` 是显式的业务逃生舱,骨架不解析,
也不对它做服务端内容审核。

### 只出现在 Push 里的 kind

不占 seq、不落库,客户端不能把它当历史消息:

| kind | body | 谁写 | 客户端做什么 |
|---|---|---|---|
| `read` | `linkx.read.v1.ReadReceipt` | pusher,从 NATS 已读事件(`linkx.read.receipt`)构造 | 只更新已读状态;`Seq=0`,不按 seq 排序/合并 |

已读状态本身存在 `conv_read(conv_id, uid, last_seq, updated_ts)`,不是消息流的一部分。
实时回执只推单聊;群聊不推,`GetReads` 是丢包兜底。

### `revoke` 的 mode

`Revoke.mode` 是**同一性质下的属性**,不是新 kind:

| mode | 谁发起 | 客户端文案 |
|---|---|---|
| `SELF`(及零值 `UNSPECIFIED`) | 发送者本人,经网关 | 「某某撤回了一条消息」 |
| `MODERATION` | 管理后台,经 `AdminRevoke` | 「该消息已被移除」 |

判据:多一个 kind 要多一套渲染与合并分支;多一个 enum 值只多一个 `case`,合并逻辑
完全复用。`Revoke.target_sender` 由服务端填;记录的 `sender` 是操作人(后台账号)。

### bot 与通话记录都不加 kind

它们是 `kind=""` + 不同的 `Content` 分支(`text` / `call`)。客户端区分「机器人发的」
靠 `Content.text` 里的字段或 `conv_member` 资料,区分「通话记录」靠 `Content.call` ——
与「这是图片」用同一个渲染入口。给它们各加一个 kind 会让 `history.Message.body`
失去统一语义:同一个字段要按 kind 解成三种不同的 protobuf。

通话的**信令**不进消息流,只有通话结束后的**记录**进流。群通话只写一条,用
`participants` 表达参与者。

### 加一个 kind 时必须回答的四个问题

1. **它是「性质」还是「内容」?** 只有改变「这条记录该怎么被解释」的才配一个新
   kind。通话记录、投票、红包含义上是内容,走 `Content`(`call`、`custom`)。
   判错方向的代价:客户端要为它写第二套渲染入口。
2. **客户端不认识它时怎么办?** 必须能忽略而不是崩溃。客户端一律按 `kind` 分派、
   遇到未知值就丢掉这一条,不能假设 kind 一定在表里。
3. **它占 seq 吗?** 占了就是流的一部分:归档、历史、推送、SDK 游标都要能处理。
   不占 seq 的状态(正在通话、正在输入)不该做成消息。
4. **谁能写?** 凡是客户端能自报 kind 的路径都是漏洞 —— 它能伪造「X 退群了」或
   「这条被撤回了」。所以 `CMD_SEND` 不带 kind,每个 kind 都有自己的入口。

### 为什么不用 enum

流内 kind 在 Kafka header、`conv_msg.kind`、`Push.kind` 三处原样透传;`read` 只走
`Push.kind`。用 string 省掉三层映射表,代价是拼错不报错 —— 由本表和 `deliver`
包的常量守住:**除空串外,所有 kind 都必须在这里有一行,且在 `deliver` 包里有常量。**

## 怎么验证

- `go test ./internal/deliver ./internal/store`:kind 常量与落库原样保留。
- `go test ./internal/pusher`:`read` 构造、`offline` 只对空 kind 发事件。
- `e2e -revoke` / `e2e -admin` / `e2e -read`:三种入口各自的 kind 与合并行为。
- 新增 kind 后跑 `go run ./tools/docsgen -check`,确认 frontmatter 与链接;注册表
  本身仍需人工核对,工具不会检查线上出现了哪些 kind。

## 相关

- [业务语义与撤回/已读](business.md)
- [下行推送](pushing.md)
- [一条消息的一生](../../overview/message-lifecycle.md)
- [网关协议与命令](../gateway/commands.md)
