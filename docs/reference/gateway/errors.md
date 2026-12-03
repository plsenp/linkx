---
id: gateway-errors
title: 网关错误码与重试语义
type: reference
status: active
area: gateway
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: gateway-protocol, gateway-commands, message-lifecycle
---

# 网关错误码与重试语义

> TL;DR:`Error.code` 是枚举数值,不是字符串;`TIMEOUT` 表示「可能已写」且网关会断连,
> `RETRY` 表示「确定没写」且连接保持。客户端按数值分支,`msg` 只用于人读日志。
> 适用:客户端/SDK 错误处理与网关排障 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- `Error{code, msg}` 走 `CMD_ERROR`;`code` 是 `linkx.gateway.v1.ErrorCode` 枚举。
- 只有 `TIMEOUT`(4)与 `RETRY`(10)鼓励重发,但一个可能已写、一个确定没写。
- `TIMEOUT` 后连接会被网关关闭;重连后必须用**同一个 `cmid`** 重发,靠去重拿回原 seq。
- `KICKED` 后不要立刻重连,否则同 uid 同 device 会两边互踢。
- 推送没有业务错误码:下行是尽力而为,可靠投递靠 `(conv, seq)` 落库 + 重连拉历史。

## 细节

### 错误码表

| 值 | ErrorCode | 含义 | 客户端动作 |
|---|---|---|---|
| 1 | `UNAUTHED` | 未认证就发了非 Auth 命令 | 先发 `CMD_AUTH` |
| 2 | `AUTH_FAILED` | token 无效 | 换 token;连接未断 |
| 3 | `BAD_REQUEST` | payload 解析失败 / 缺字段 / 被 sequencer 拒绝 | 修 bug,别原样重发 |
| 4 | `TIMEOUT` | 等 seq 超时,**可能已写** | 网关会断连;重连后用同 cmid 重发 |
| 5 | `INTERNAL` | 下游故障 | 退避后重试 |
| 6 | `KICKED` | 同 uid 同 device 顶号 | 不要立刻重连,否则两边互踢 |
| 7 | `UNSUPPORTED_PROTO` | 客户端协议版本超上限 | 提示升级 App,别重试 |
| 8 | `FORBIDDEN` | 不是这个会话的成员,不能读它的历史 | 不要重试,也别提示「网络错误」 |
| 9 | `NOT_FOUND` | 要的东西不存在或已过期(导出任务) | 重建任务,别重发同一个请求 |
| 10 | `RETRY` | 服务端暂时不可用,但**确定没写** | 连接保持;退避后原样重发 |
| 100 | `NOT_IN_GROUP` | 发送者不在会话里 | 不重试 |
| 101 | `MUTED` | 被禁言 | 不重试,`msg` 里有截止时间 |
| 102 | `BLOCKED` | 被拉黑或全局封禁 | 不重试 |
| 103 | `CONV_NOT_FOUND` | 会话不存在或已解散 | 不重试 |
| 104 | `CONTENT_REJECTED` | 内容不合规(空/超长) | 改内容再发 |
| 105 | `REVOKE_DENIED` | 这条不能撤回:不是你的 / 不是用户消息 / 目标不存在 | 不重试 |
| 106 | `REVOKE_EXPIRED` | 超过撤回时间窗口 | 不重试,提示「超过 N 分钟」 |
| 107 | `PRECONDITION` | 权限够,但会话当前状态不允许(已解散/群主退群/目标不在群) | 不重试,提示 msg 里的原因 |
| 108 | `ALREADY_EXISTS` | 资源已存在(建群撞上自己刚建的 conv_id) | 视为重试成功 |

`code` 是线上契约,新增只能追加;**不要用 `msg` 做分支**,它只用于日志和兜底 UI。

### TIMEOUT 与 RETRY

两者都鼓励重发,但语义相反:

| | `TIMEOUT`(4) | `RETRY`(10) |
|---|---|---|
| 记录是否可能已写 | 可能已进 raw | 确定没写 |
| 连接 | 网关返回 error 并关闭 | 保持 |
| 重发方式 | 重连后同 `cmid` 重发 | 退避后原样重发 |
| 兜底 | sequencer 去重拿回原 seq | 不会产生重复 |

网关 `Send` 的映射规则:

- `FailedPrecondition` / `InvalidArgument`:确定没进 raw,回 `RETRY` 并保持连接。
- 其余下游错误(超时/不可用):记录可能已进 raw,回 `TIMEOUT` 并返回 error 让 gwx
  关闭连接。继续处理后续帧会让客户端看到的确认顺序与实际 seq 顺序错位。

**撤回是刻意的例外:失败不回 error、不断连接。** 撤回失败就是没成,同 `cmid` 重发
会命中去重;它不影响后续消息的确认顺序,不值得为一次越权撤回或超时踢掉连接。

### 业务错误为什么要分开

- `REVOKE_DENIED` 与 `REVOKE_EXPIRED` 分开:前者是「这条不属于你或不能撤」,后者是
  「撤晚了」。对用户是两句不同的话,压成一个码就只能说「撤回失败」。
- `PRECONDITION` 与 `FORBIDDEN` 分开:一个是「你没有权限」,一个是「权限够了,但群
  已经解散了」。两者的 UI 提示不同,压成一个码客户端只能笼统地说「操作失败」。
- `NOT_IN_GROUP` 与 `CONV_NOT_FOUND` 分开:前者是「你不在」,后者是「会话没了」。
  `CMD_HISTORY` 则刻意合并:会话不存在、不是成员、已退群一律 `FORBIDDEN`,分开
  报错等于确认「这个群存在」。

### 命令与连接行为

| 命令 | 失败时是否断连 | 说明 |
|---|---|---|
| `CMD_AUTH` | 否 | `AUTH_FAILED` 后仍可换 token 重试;`UNSUPPORTED_PROTO` 不重试 |
| `CMD_SEND` | `TIMEOUT` 断,`RETRY` / 业务拒绝不断 | 见上表 |
| `CMD_REVOKE` | 否 | 失败不占 seq,不影响后续确认顺序 |
| `CMD_READ` | 否 | 已读是尽力而为的状态上报 |
| `CMD_CONV_OP` | 否 | 不占 seq;失败不影响确认顺序 |
| 历史 / 导出 | 否 | 权限错误映射为 `FORBIDDEN` |

### 特殊路径

- **历史**:单条消息撑满整帧时返回 `INTERNAL` 而不是空页,否则客户端会拿同一锚点
  无限重试。权限在 `history.Service` 判定,网关只做错误映射。
- **导出**:任务不存在或已过期返回 `NOT_FOUND`;过期后重新创建任务,不要重发同一个
  `task_id`。下载走独立 HTTP 端点,Token 过期是 HTTP 404,不是 `CMD_ERROR`。
- **后台撤回**:目标不在热区返回 `NOT_FOUND`(业务拒绝,不是超时);管理端违规调用
  由 `internal/caller` 白名单返回 gRPC `PermissionDenied`,不到网关错误码这一层。
- **推送**:`GatewayPushService.Push` 没有业务拒绝档;单条连接写失败只计入 `failed`,
  RPC 仍成功。网关整体不可达是 gRPC error,由 pusher 退避重试;重复推送安全,
  客户端按 `(conv, seq)` 去重。

### 客户端重试建议

1. `TIMEOUT`:退避重连,带同一 `cmid` 重发;不要换 cmid,否则会产生第二条消息。
2. `RETRY` / `INTERNAL`:指数退避后重发。客户端现有重试窗口约 3s / 15s / 60s,
   之后应放弃并提示。
3. `KICKED`:先停止当前连接,等旧连接完全退出后再重连;不要立即重试。
4. 认证类(`AUTH_FAILED` / `UNSUPPORTED_PROTO`):换 token 或升级客户端。
5. 业务类(100–108):不要自动重试,按 `msg` 提示用户。

> 已知竞态:消息已拿到 seq 但 ack 丢了,之后用户退群,他重发同一条会被拒绝——而那条
> 消息其实已经进了会话流。窗口就是上述重试窗口;当前接受,不在网关层解决。

## 验证

```bash
go test ./internal/gateway/        # 错误码映射、超时关连接、认证失败保持连接
go test ./internal/ingress/...     # 校验拒绝与 RETRY/TIMEOUT 的区分
```

e2e 覆盖:非成员拉历史 `FORBIDDEN`、撤回别人的消息 `REVOKE_DENIED`、超窗口
`REVOKE_EXPIRED`、撤回不存在的 seq 返回 `TIMEOUT`、后台撤回热区外 `NOT_FOUND`、
非成员上报已读 `FORBIDDEN`。完整套件见 [端到端验证](../../runbooks/e2e.md)。

## 相关

- [网关接入协议](protocol.md)
- [网关命令与 payload](commands.md)
- [一条消息的一生](../../overview/message-lifecycle.md)
- [排障手册](../../runbooks/incident.md)
