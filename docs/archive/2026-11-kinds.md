# `kind` 注册表

> 状态:**当前实现**。新增/修改 kind 时必须在同一个 PR 更新本表与
> `internal/deliver/deliver.go` 的常量。

一条消息的 `kind` 表达它的**性质**,`body` 表达它的**内容**。两者是正交的:
`kind="conv_event"` 的 body 是 `ConvEvent`,`kind="revoke"` 的 body 是
`Revoke`,`kind=""` 的 body 是 `Content`。

加一个 kind 的成本极低 —— store / history / pusher / 归档全程透传,**没有
任何东西会拦住你加错**。所以这份表必须有人维护:没有它,半年后没人知道
线上有哪些 kind、各自的 body 是什么格式。

**流内 kind** 占 seq、会落 `conv_msg`、进历史与归档:

| kind | body | 谁写 | 客户端做什么 |
|---|---|---|---|
| `""` | `linkx.msg.v1.Content` | 客户端经 `CMD_SEND`,或服务端经 `SendAsService` | 按 `Content` 的分支渲染 |
| `conv_event` | `linkx.conv.v1.ConvEvent` | relay(outbox),进程内 | 更新会话状态(成员、群名、禁言) |
| `revoke` | `linkx.msg.v1.Revoke` | ingress 的 `Revoke`(本人)或 `AdminRevoke`(后台) | 把 `target_seq` 那条标记为已撤回 |
| `card_update` | `linkx.msg.v1.CardUpdate` | ingress 的 `UpdateCardState`(业务系统调用) | 不渲染气泡;按 `target_seq` 找到卡片,`revision` 更大则就地更新 |

**只出现在 Push 里的 kind** 不占 seq、不落库,客户端不能把它当历史消息:

| kind | body | 谁写 | 客户端做什么 |
|---|---|---|---|
| `read` | `linkx.read.v1.ReadReceipt` | pusher,从 NATS 已读事件构造 | 只更新已读状态;`Seq=0`,不按 seq 排序/合并 |

`revoke` 的 `Revoke.mode` 是**同一性质下的属性**,不是新 kind:

| mode | 谁发起 | 客户端文案 |
|---|---|---|
| `SELF`(及零值) | 发送者本人,经网关 | 「某某撤回了一条消息」 |
| `MODERATION` | 管理后台,经 `AdminRevoke` | 「该消息已被移除」 |

判据见下面第 1 条的补充:多一个 kind 要多一套渲染与合并分支;多一个 enum
值只多一个 case,合并逻辑完全复用。

**bot 与通话记录都不加 kind。** 它们是 `kind=""` + 不同的 `Content` 分支
(`text` / `call`)。客户端区分「这是机器人发的」靠 `Content.text` 里的字段或
`conv_member` 的资料,区分「这是通话记录」靠 `Content.call` —— 与「这是图片」
用同一个渲染入口。给它们各加一个 kind 会让 `history.Message.body` 失去统一的
语义:同一个字段要按 kind 解成三种不同的 protobuf。

## 加一个 kind 时必须回答的四个问题

1. **它是「性质」还是「内容」?** 只有改变「这条记录该怎么被解释」的才配
   一个新 kind。通话记录、投票、红包含义上是内容,走 `Content`(`call`、
   `custom`)。判错方向的代价:客户端要为它写第二套渲染入口。
2. **客户端不认识它时怎么办?** 必须能忽略而不是崩溃。所以客户端一律按
   `kind` 分派、遇到未知值就丢掉这一条,不能假设 kind 一定在表里。
3. **它占 seq 吗?** 占了就是流的一部分:归档、历史、推送、SDK 游标都要能
   处理。不占 seq 的状态(正在通话、正在输入)不该做成消息。
4. **谁能写?** 凡是客户端能自报 kind 的路径都是漏洞 —— 它能伪造「X 退群了」
   或「这条被撤回了」。所以 `CMD_SEND` 不带 kind,每个 kind 都有自己的入口。

## 为什么不用 enum

流内 kind 在 kafka header、`conv_msg.kind`、`Push.kind` 三处原样透传;
`read` 只走 `Push.kind`。用 string 省掉三层映射表,代价是拼错不报错 ——
由本表和 `deliver` 包的常量守住:**除空串外,所有 kind 都必须在这里有一行,
且在 `deliver` 包里有常量。**
