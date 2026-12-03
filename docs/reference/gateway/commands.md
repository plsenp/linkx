---
id: gateway-commands
title: 网关命令与 payload
type: reference
status: active
area: gateway
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: gateway-protocol, gateway-errors, messaging-kinds
---

# 网关命令与 payload

> TL;DR:`Cmd` 是 1 字节枚举,当前定义了 1–29;每个命令对应一个 protobuf message,
> 不额外带类型标记。业务关联用 `cmid`,帧头 `seq` 只用于匹配本次请求的响应。
> 适用:客户端/SDK 接入与网关命令扩展 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 命令值集中在 `linkx.gateway.v1.Cmd`,`uint8` 是稀缺资源,新功能优先复用一对命令
  (如 `CMD_CONV_OP`),不要一个操作占用一个编号。
- 客户端只应依赖**命令编号与 payload 语义**;不认识的 `Cmd` 必须忽略。
- `CMD_SEND` 的 ack 只表示已定序,不表示已落库或已推送。
- 失败后是否重发由命令决定:发送类看 `TIMEOUT` / `RETRY`,已读、会话管理类失败
  **不断连接**也不占 seq。

## 细节

### 命令表(1–29)

方向 C→S 为客户端发往服务端,S→C 反之。payload 类型均在
`proto/linkx/gateway/v1/gateway.proto`。

| 值 | Cmd | 方向 | payload |
|---|---|---|---|
| 1 | `CMD_AUTH` | C→S | `AuthRequest{token, device, proto}` |
| 2 | `CMD_AUTH_OK` | S→C | `AuthOK{uid}` |
| 3 | `CMD_SEND` | C→S | `SendRequest{conv, cmid, body}` |
| 4 | `CMD_SEND_ACK` | S→C | `SendAck{cmid, seq, dup}` |
| 5 | `CMD_PING` | C→S | 空 |
| 6 | `CMD_PONG` | S→C | 空 |
| 7 | `CMD_ERROR` | S→C | `Error{code, msg}` |
| 8 | `CMD_PUSH` | S→C | `Push{conv, seq, body, sender, ts, kind}`,由 `GatewayPushService` 投递 |
| 9 | `CMD_KICK` | S→C | `Kick{reason}`,随后排空关闭 |
| 10 | `CMD_HISTORY` | C→S | `HistoryRequest{conv, direction, seq, limit}` |
| 11 | `CMD_HISTORY_RESULT` | S→C | `HistoryResult{msgs, has_more, older, gap_in_cold}`,帧头 Seq 与请求一致 |
| 12 | `CMD_HISTORY_EXPORT_CREATE` | C→S | `ExportCreateRequest{conv, direction, seq, limit}` |
| 13 | `CMD_HISTORY_EXPORT_CREATE_RESULT` | S→C | `ExportCreateResult{task}` |
| 14 | `CMD_HISTORY_EXPORT_GET` | C→S | `ExportGetRequest{task_id, refresh}` |
| 15 | `CMD_HISTORY_EXPORT_GET_RESULT` | S→C | `ExportGetResult{task}` |
| 16 | `CMD_REVOKE` | C→S | `RevokeRequest{conv, cmid, target_seq}` |
| 17 | `CMD_REVOKE_ACK` | S→C | `RevokeAck{cmid, seq, dup}`,`seq` 是**撤回记录自己**的 |
| 18 | `CMD_READ` | C→S | `ReadRequest{conv, seq}` |
| 19 | `CMD_READ_ACK` | S→C | `ReadAck{conv, last_seq}`,`last_seq` 是**落库后**的位置 |
| 20 | `CMD_READ_QUERY` | C→S | `ReadQuery{conv, uids}`,`uids` 空表示查自己 |
| 21 | `CMD_READ_QUERY_RESULT` | S→C | `ReadQueryResult{reads}` |
| 22 | `CMD_DIALOGS` | C→S | `DialogsRequest{after_conv}`;空 payload = 第一页 |
| 23 | `CMD_DIALOGS_RESULT` | S→C | `DialogsResult{dialogs, has_more, next_conv}`,只有群会话 |
| 24 | `CMD_CONV_OP` | C→S | `ConvOpRequest{oneof op}`:create / add / remove / dissolve / transfer_owner / update_info |
| 25 | `CMD_CONV_OP_RESULT` | S→C | `ConvOpResult{}`,空;状态变化全部由 `conv_event` 推送到达 |
| 26 | `CMD_CONV_MEMBERS` | C→S | `ConvMembersRequest{conv, include_left, after_uid}` |
| 27 | `CMD_CONV_MEMBERS_RESULT` | S→C | `ConvMembersResult{members, info, has_more, next_uid}` |
| 28 | `CMD_PROFILES` | C→S | `ProfilesRequest{uids}`,最多 200 个 |
| 29 | `CMD_PROFILES_RESULT` | S→C | `ProfilesResult{profiles}` |

读请求的响应通过**帧头 Seq 与请求关联**(`CMD_HISTORY_RESULT` 的帧头 Seq 与请求一致),
不要把响应里的消息 `seq` 当请求号。

### 发送、撤回与幂等

- `SendRequest` 没有 `kind` 字段:客户端不能伪造 `conv_event` / `revoke` /
  `card_update`,这些由服务端 relay 或专用 RPC 构造。
- `CMD_SEND_ACK.seq` 是会话内消息序号;`dup=true` 表示命中了 sequencer 去重,
  拿回的是第一次分配的 seq。重试必须用**同一个 `cmid`**。
- `CMD_REVOKE` 不是「带特殊 body 的 `CMD_SEND`」:正文由服务端构造
  (`target_sender` 要查库),客户端只给 `target_seq`。
- `CMD_REVOKE_ACK.seq` 是这条**撤回记录**的 seq,不是 `target_seq`。撤回也占一个
  位置,客户端按它去重与排序。
- 撤回的原文原样保留,追加一条 `kind=revoke` 记录;热区窗口外返回 `REVOKE_EXPIRED`。
- 撤回失败是刻意的例外:不关连接、不占 seq,同 `cmid` 重发会命中去重。

### 已读(18–21)

`CMD_READ` / `CMD_READ_ACK` / `CMD_READ_QUERY` 不是消息:已读位置不占 seq、不进
历史、不进归档。失败时网关**不断连接**(与 `CMD_SEND` 相反)——已读是尽力而为的
状态上报,客户端下次打开会话再报一次就补回来了。

但「读到了」这个**动作**会以回执推送(`kind="read"`)通知单聊对方:MarkRead 落库后
经 NATS 发事件,pusher 推给对方,fire-and-forget;丢了由 `CMD_READ_QUERY` 拉取兜底。
群聊不推:回执没有消费者,全员广播纯属浪费。

`CMD_READ_ACK.last_seq` 是落库后的位置,不是上报值。上报旧值不会让指针倒退。

### 历史(10–15)

历史查询走同一条长连接,不开单独 HTTP 入口:打开会话前必然已有一条认证过的连接,
单独开入口要重做认证并多付一次握手。`uid` 不在请求里,网关从连接上取;权限在
`history.Service` 判定,网关只把 `PermissionDenied` 翻成 `FORBIDDEN`。

| direction | `seq` | 用途 |
|---|---|---|
| `BACKWARD`(默认) | 0 = 从最新开始 | 往上翻历史 |
| `FORWARD` | 0 = 从最旧开始 | 补齐断线期间的缺口 |

- `limit` 管条数,默认 50、上限 200;网关还会按帧预算(默认 64KB)再截一次字节。
- `msgs` 一律升序,与方向无关;看到 `has_more` 就继续翻,别假设「要多少给多少」。
- 单条消息撑满整帧时返回 `INTERNAL`,不返回空页:空页会让客户端拿同一锚点无限重试。
- 截断方向必须跟翻页方向走:BACKWARD 保留最新的,FORWARD 保留最旧的;否则会永久
  丢掉一段 seq。
- `older` 表示更早数据在冷区还是已过期(`NONE` / `ARCHIVED` / `EXPIRED`);
  冷读是异步导出,先建任务再轮询,成功后走独立 HTTP 端点(`:9095`)下载。

### 会话与资料(22–29)

- `CMD_DIALOGS` 只返回群会话,单聊不落 `conv` 表;空 payload 为第一页。
- `CMD_CONV_OP` 是一个命令而不是每操作一对:`Cmd` 上限只有 255,而各操作的响应
  形状统一(成功/失败),状态变化全部通过已有的 `conv_event` 推送到达。oneof 的每个
  分支是独立 message,服务端按 case 分发。
- `CMD_CONV_OP` 的 **actor 由网关从连接填**,客户端没有自报字段。失败不断连接,
  不占 seq。
- 操作被受理(`CMD_CONV_OP_RESULT`)与状态变化(`conv_event` 推送)是两条通道:
  建群没有事件(刚建时只有 owner),加人/踢人/解散全员(含操作者)各收一条。
- **网关的下游白名单必须放行 ConvService**:`internal/caller` 默认拒绝,网关 caller
  的 allow 列表里没有 `/linkx.conv.v1.ConvService/*` 时,所有群管理命令都会被 core
  以 `FORBIDDEN` 拒掉。表现是「网关在跑、客户端报无权限」,与业务权限错误无法区分。
- `CMD_PROFILES` 一次最多 200 个 uid;未同步的 uid 被跳过,不是错误。

### `CMD_PUSH` 的 kind

`Push.kind` 区分推送类别,客户端按它分支:

| kind | body | Seq | 说明 |
|---|---|---|---|
| `""` | `msgv1.Content` | 消息 seq | 用户消息,占会话流的一个位置 |
| `conv_event` | `convv1.ConvEvent` | 事件 seq | 建群/加人/退群/解散,**占 seq** |
| `revoke` | `msgv1.Revoke` | 撤回记录 seq | 撤回也是追加记录,占 seq |
| `card_update` | `msgv1.CardUpdate` | 卡片更新记录 seq | 占 seq;客户端不渲染气泡,按 `target_seq` + `revision` 合并到原卡片 |
| `read` | `readv1.ReadReceipt` | **恒 0** | 已读回执,**不占 seq**,按 kind 分支并忽略序号 |

`kind` 一路由服务端透传:`deliver.Outbound.Kind` → raw header → `OutboxRow.Kind` →
kafka-seq header。完整的 body 与写入方见 [kind 注册表](../messaging/kinds.md)。

### 优先级与未知命令

`CMD_PONG` / `CMD_ERROR` / `CMD_KICK` 走高优先级写队列,不被业务消息积压拖住。
新加命令时客户端必须能忽略未知 `Cmd`;服务端也不假设客户端实现了最新命令集。

## 验证

```bash
go test ./internal/gateway/     # 命令分发、dup、畸形 payload、Ping/Pong、顶号
make proto                      # 命令或 payload 改动后重生成
```

端到端套件覆盖:同 `cmid` 重发拿回原 seq、历史分页与帧预算截断、非成员
`FORBIDDEN`、撤回 `REVOKE_DENIED` / `REVOKE_EXPIRED`、已读指针与未读数、会话管理
权限映射。跑法与断言数见 [端到端验证](../../runbooks/e2e.md)。

## 相关

- [网关接入协议](protocol.md)
- [网关错误码与重试语义](errors.md)
- [kind 注册表](../messaging/kinds.md)
- [一条消息的一生](../../overview/message-lifecycle.md)
