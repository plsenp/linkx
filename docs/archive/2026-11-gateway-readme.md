# gateway

长连接接入层。把 gwx 的会话事件翻译成 ingress 的投递请求,再把 seq 回复下发
给客户端。**本层不做排序**,seq 由 sequencer 分配。

```
客户端 ──WS/裸TCP──> std + mux + wsstream ──> gwx.Server ──> Handler
                                                                │
                                                    Sender(ingress)
                                                                │
                                            raw topic ──────────┘
                                                                │
                                              NATS reply <── sequencer
                                                                │
                                                    CmdSendAck ─┘
```

## 协议分两层

**外层**是 gwx 的 LengthField v2,负责分帧:

```
|4B 总长|1B version|1B cmd|4B seq|1B extLen|ext|payload|
```

- `version` 是 gwx 的帧格式版本,当前恒为 1,业务不要用它做协议版本。
- `cmd` 取 `linkx.gateway.v1.Cmd` 的枚举值,线上宽度 1 字节(上限 255)。
- `seq` 是**连接内**的请求关联号,重连归零。它不是消息身份,业务关联键是 `cmid`。
- `ext` 是 gwx 的 TLV 扩展区,当前未使用(留给 trace id / 路由键)。

**内层**是 protobuf,message 类型由 Cmd 决定,不额外带类型标记。

定义在 [`proto/linkx/gateway/v1/gateway.proto`](../../proto/linkx/gateway/v1/gateway.proto),
`.pb.go` 就地生成在同目录并入库。改协议后跑 `make proto`。

## 命令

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
| 17 | `CMD_REVOKE_ACK` | S→C | `RevokeAck{cmid, seq, dup}`,seq 是**撤回记录自己**的 |
| 18 | `CMD_READ` | C→S | `ReadRequest{conv, seq}` |
| 19 | `CMD_READ_ACK` | S→C | `ReadAck{conv, last_seq}`,last_seq 是**落库后**的位置 |
| 20 | `CMD_READ_QUERY` | C→S | `ReadQuery{conv, uids}`,uids 空表示查自己 |
| 21 | `CMD_READ_QUERY_RESULT` | S→C | `ReadQueryResult{reads}` |
| 22 | `CMD_DIALOGS` | C→S | `DialogsRequest{after_conv}`;空 payload = 第一页 |
| 23 | `CMD_DIALOGS_RESULT` | S→C | `DialogsResult{dialogs, has_more, next_conv}`,只有群会话 |
| 24 | `CMD_CONV_OP` | C→S | `ConvOpRequest{oneof op}`:create / add / remove / dissolve / transfer_owner / update_info |
| 25 | `CMD_CONV_OP_RESULT` | S→C | `ConvOpResult{}`,空 —— 状态变化全部由 conv_event 推送到达 |
| 26 | `CMD_CONV_MEMBERS` | C→S | `ConvMembersRequest{conv, include_left, after_uid}` |
| 27 | `CMD_CONV_MEMBERS_RESULT` | S→C | `ConvMembersResult{members, info, has_more, next_uid}` |
| 28 | `CMD_PROFILES` | C→S | `ProfilesRequest{uids}`,最多 200 个 |
| 29 | `CMD_PROFILES_RESULT` | S→C | `ProfilesResult{profiles}` |

`CMD_REVOKE` 不是「带特殊 body 的 `CMD_SEND`」:撤回的正文由服务端构造
(`target_sender` 要查库),客户端只给 `target_seq`。
`CMD_READ` 那三条不是消息:已读位置不占 seq、不进历史、不进归档。失败时
网关**不断连接**(与 `CMD_SEND` 相反)—— 已读是尽力而为的状态上报,失败了
客户端下次打开会话再报一次就补回来了。

但「读到了」这个**动作**会以回执推送(`kind="read"`,见上表)通知单聊对方:
MarkRead 落库后经 NATS 发事件,pusher 推给对方 —— fire-and-forget,丢了由
`CMD_READ_QUERY` 拉取兜底。群聊不推:回执没有任何消费者,全员广播纯属浪费。

`CMD_REVOKE_ACK.seq` 是这条撤回记录的 seq,不是 `target_seq` —— 撤回也占一个
位置,客户端按它去重与排序。

`CMD_CONV_OP` 是一个命令而不是每操作一对:`Cmd` 是 uint8(上限 255),是最稀缺
的协议资源;而各操作(create / add / remove / dissolve / transfer_owner /
update_info)的响应形状统一(成功/失败),状态变化全部通过已有的
`conv_event` 推送到达。它与 `CMD_REVOKE` 当初拒绝的「带特殊 body 的 Send」
不矛盾 —— 那里是同一字段 Content/Revoke 二义且分支依据是客户端可控字段,
这里 oneof 的每个分支是独立 message,服务端按 case 分发。三条要点:

- **actor 由网关从连接填**,客户端没有自报字段。ConvService 的 actor_uid
  从此有两个来源:gRPC 直连(内部调用方/后台/e2e)与网关(客户端,网关填)。
- **失败不断连接**(与 CMD_READ 同款):不占 seq,不影响确认顺序。
- **操作被受理(Result)与状态变化(推送)是两条通道**:建群没有事件
  (刚建时只有 owner),加人/踢人/解散全员(含操作者)各收一条 conv_event。
  客户端等 ack 用帧头 Seq 关联,等变化看推送。

**网关的下游白名单必须放行 ConvService**:`internal/caller` 是默认拒绝,
网关 caller 的 allow 列表里没有 `/linkx.conv.v1.ConvService/*` 时,
所有群管理命令都会被 core 以 FORBIDDEN 拒掉 —— 表现是「网关在跑、
客户端报无权限」,与业务权限错误无法区分。见 `cmd/*/config.example.json`。

`CMD_PONG` / `CMD_ERROR` / `CMD_KICK` 走高优先级写队列,不被业务消息积压拖住
(见 `gwx.WithPriority`)。

**客户端必须忽略不认识的 Cmd。** 否则服务端每加一个命令都要强制升级客户端。

### `CMD_PUSH` 的 kind

`Push.kind` 区分推送的类别,客户端按它分支:

| kind | body | Seq | 说明 |
|---|---|---|---|
| `""` | `msgv1.Content` | 消息 seq | 用户消息,占会话流的一个位置 |
| `conv_event` | `convv1.ConvEvent` | 事件 seq | 建群/加人/退群/解散,**占 seq**(它就是会话流里的追加记录) |
| `revoke` | `msgv1.Revoke` | 撤回记录 seq | 撤回也是追加记录,占 seq |
| `card_update` | `msgv1.CardUpdate` | 卡片更新记录 seq | 追加记录,占 seq;客户端不渲染气泡,按 `target_seq` + `revision` 合并到原卡片 |
| `read` | `readv1.ReadReceipt` | **恒 0** | 已读回执,**不占 seq** —— 高频上报会把消息流打爆,丢了由 GetReads 拉取兜底,所以它走 NATS fire-and-forget,客户端按 kind 分支、忽略序号 |

## 错误码

`Error.code` 是枚举,不是字符串;客户端按数值分支。`Error.msg` 只用于人读日志。

| 值 | ErrorCode | 含义 | 客户端动作 |
|---|---|---|---|
| 1 | `UNAUTHED` | 未认证就发了非 Auth 命令 | 先发 `CMD_AUTH` |
| 2 | `AUTH_FAILED` | token 无效 | 换 token;连接未断 |
| 3 | `BAD_REQUEST` | payload 解析失败 / 缺字段 / 被 sequencer 拒绝 | 修 bug,别原样重发 |
| 4 | `TIMEOUT` | 等 seq 超时,**可能已写** | 网关会断连;重连后用同 cmid 重发,命中去重拿回原 seq |
| 5 | `INTERNAL` | 下游故障 | 退避后重试 |
| 6 | `KICKED` | 同 uid 同 device 顶号 | 不要立刻重连,否则两边互踢 |
| 7 | `UNSUPPORTED_PROTO` | 客户端协议版本超上限 | 提示升级 App,别重试 |
| 8 | `FORBIDDEN` | 不是这个会话的成员,不能读它的历史 | 不要重试,也别提示「网络错误」 |
| 9 | `NOT_FOUND` | 要的东西不存在或已过期(导出任务) | 重建任务,别重发同一个请求 |
| 10 | `RETRY` | 服务端暂时不可用,但**确定没写**(校验组件故障/NATS 断连) | 连接保持;退避后原样重发 |
| 100 | `NOT_IN_GROUP` | 发送者不在会话里 | 不重试 |
| 101 | `MUTED` | 被禁言 | 不重试,`msg` 里有截止时间 |
| 102 | `BLOCKED` | 被拉黑或全局封禁 | 不重试 |
| 103 | `CONV_NOT_FOUND` | 会话不存在或已解散 | 不重试 |
| 104 | `CONTENT_REJECTED` | 内容不合规(空/超长) | 改内容再发 |
| 105 | `REVOKE_DENIED` | 这条不能撤回:不是你的 / 不是用户消息 / 目标不存在 | 不重试 |
| 106 | `REVOKE_EXPIRED` | 超过撤回时间窗口 | 不重试,提示「超过 N 分钟」 |
| 107 | `PRECONDITION` | 权限够,但会话当前状态不允许(已解散/群主退群/目标不在群) | 不重试,提示 msg 里的原因 |
| 108 | `ALREADY_EXISTS` | 资源已存在(建群撞上自己刚建的 conv_id) | 视为重试成功 |

`TIMEOUT` 与 `RETRY` 都鼓励重发,但语义不同:`TIMEOUT` 是「可能已写」,
网关会断连,客户端重连后必须用**同一个 cmid** 重发;`RETRY` 是「确定没写」,
连接保持,退避后原样重发即可。前者靠去重兜底,后者不会产生重复。

`REVOKE_DENIED` 与 `REVOKE_EXPIRED` 分开:前者是「这条不属于你或不能撤」,
后者是「撤晚了」。对用户是两句不同的话,压成一个码就只能说「撤回失败」。

`PRECONDITION` 与 `FORBIDDEN` 分开的理由相同:一个是「你没有权限」,
一个是「权限够了,但群已经解散了」。两者的 UI 提示不同,压成一个码
客户端就只能笼统地说「操作失败」。

## 协议版本

`AuthRequest.proto` 是客户端实现的协议版本,0 视为 1(老客户端不会填)。
服务端上限是编译期常量 `maxProtocolVersion`(当前为 1,不是配置项),超出直接
回 `UNSUPPORTED_PROTO`。

这个字段和帧头的 `version` 不是一回事:后者是 gwx 的帧格式版本,业务无权解释。

## TLS

配了 `tls.cert_file` + `tls.key_file` 就启用，**整条监听链路强制 TLS**：
监听器被 `tls.NewListener` 包装，解密后的字节流才交给 mux 做帧/WS 分流。

```
客户端 ──TLS──> std(tls.NewListener) ──解密流──> mux ──> 帧 / WS
```

所以：

| 客户端用 | 结果 |
|---|---|
| `tls://gw:8080` + LengthField 帧 | ✅ |
| `wss://gw:8080` | ✅ |
| `ws://gw:8080` | ❌ 握手阶段失败 |
| `tcp://gw:8080` 明文帧 | ❌ 服务端读 TLS 记录头就关闭，客户端拿到 EOF |

**不做「同端口同时收明文与 TLS」。** mux 支持（它按首字节把 `0x16` 分给 TLS、
`0x00` 分给裸帧），但那样「服务端支持 TLS」就退化成「客户端自觉用 TLS」——
一个配错的客户端会静默降级成明文 token，而且服务端日志里没有任何异常。
要灰度就另起一个实例，别在同一个端口上留明文入口。

代价是健康检查、内网探针也必须走 TLS。用 `openssl s_client -connect` 或
任何支持 TLS 的探针即可；这条代价换的是「不可能误配成明文」。

### 装配位置在 std，不在 mux

`mux.Config` 里也有一个 `TLS *tls.Config`，那是另一种用法：**明文端口上还要
接 TLS 客户端**（首字节 `0x16` → mux 自己握手 → 在解密流上二次嗅探）。本部署
不用它，因为 std 层的 `tls.NewListener` 更早、更彻底，而且 `std` 已经处理了
TLS 连接的写合并（`tls.Conn` 不支持 writev，逐块写会变成每帧一条 TLS record）。

两条路只能选一条：两处都配会让每个连接被 TLS 包两次，表现为握手永远超时。

### 配置

```json
"tls": {
  "cert_file": "/etc/linkx/tls/fullchain.pem",
  "key_file":  "/etc/linkx/tls/privkey.pem",
  "min_version": "1.2",
  "handshake_timeout": "10s"
}
```

- 两个路径**必须同时给**。只给一个是启动错误，不是「部分启用」——半配置的
  TLS 在运行时的表现是客户端握手失败，而失败信息只出现在客户端那边。
- `min_version` 只接受 `"1.2"`（默认）与 `"1.3"`。不提供 1.0/1.1：它们已被
  RFC 8996 弃用，开放成配置项只会让人误以为「支持」是真的。
- `handshake_timeout` 默认 10s。它与 mux 的 `SniffTimeout`(5s) 叠加，取先到的。

### 证书轮换

启动时加载一次，轮换靠滚动重启。没有做 `GetCertificate` + 文件监听：多一种
「证书从哪来」的状态就多一处能出错的地方，而滚动重启在所有部署形态下都成立。
真要免重启，改 `Config.TLS` 的构造即可，`gateway` 包拿的是 `*tls.Config`，
不关心它从哪来。

### 明文被拒的表现

不是 `CMD_ERROR`，是连接直接关。原因：TLS 握手发生在任何帧解析之前，
服务端在 `crypto/tls` 里就把明文当成畸形记录丢掉了，网关的 Handler 根本
没被调用。客户端看到的是 `EOF` 或 `connection reset`，不是业务错误码。

## 认证

`Authenticator` 把 token(和 device)换成 uid。uid 绝不能由客户端自报,
否则任何人都能冒充。

**linkx 不签发、不续期、不吊销 token** —— 那三件事归独立的认证服务。客户端
先从认证服务取 token,再带 token 连网关;网关调它换 uid,契约在
`proto/linkx/auth/v1/auth.proto`,实现在 `authclient`。三个在热路径上的机制:

| 机制 | 解决什么 |
|---|---|
| 缓存(LRU,默认 60s) | 重连风暴里同一个 token 反复来;**它同时是吊销的生效延迟上限** |
| 单飞 | 同一毫秒内同一个 token 的并发认证只打一次上游 |
| 并发上限(默认 256) | 无效 token 的随机刷会全部穿透缓存,没有它就是把认证服务交出去 |

吊销延迟的账要算清楚:正常情况下缓存过期(≤60s)后回源,拿到
`UNAUTHENTICATED` 会**立刻删缓存并拒绝**;认证服务不可用时有 stale 窗口
(默认 = CacheTTL),已认证过的用户仍可重连 —— 这买的是「认证服务滚动发布
30 秒,用户不该全部掉线」,代价是最坏吊销延迟 = cache_ttl + stale_ttl。
两条路只在「上游没给出答案」时分歧:检查过并拒绝(确定性)不兜底,
没给出答案(可用性)才兜底。

`StaticTokens` 只用于开发联调:token 明文在配置文件里、不能吊销、没有过期。
`auth_service.addr` 与 `tokens` 互斥,同时配或都不配都是启动错误 ——
两个都配会让「这次认证走的哪条路」变成一个靠猜的问题。

认证成功后调 `c.Bind(uid, device)`,由 gwx 负责:

- 同 uid 同 device 的旧连接被顶号(先发 `KICK` 再排空关闭);
- 登记到 Registry,后续 pusher 按 uid 找连接;
- 触发 `OnAuthed` 链;
- reaper 的 `AuthTimeout` 兜住一直不认证的连接。

## 超时语义

`Send` 返回错误时按「确定没写 / 可能已写」分两类:

- `FailedPrecondition` / `InvalidArgument`:确定没进 raw,回 `Error{code=RETRY}`
  并**保持连接**;客户端退避后原样重发是安全的。
- 其余下游错误(超时/不可用):那条记录可能已经进了 raw,回
  `Error{code=TIMEOUT}` 并**返回 error 让 gwx 关闭连接**。继续处理后续帧会让
  客户端看到的确认顺序与实际 seq 顺序错位。客户端重连后用**同一个 cmid**
  重发,靠去重拿回原 seq。

这是 gwx `OnMessage` 契约要求的做法(见 gwx/conn.go 的 Handler 注释)。

**撤回是刻意的例外:失败不回 error、不断连接。** 撤回失败了就是没成,同 `cmid`
重发会命中去重;它不影响后续消息的确认顺序。为一次越权撤回或一次超时踢掉
一条连接,代价远大于收益。

## 线上开销

130 字节正文的典型 IM 消息(`make bench`):

| | payload | 含 11B 帧头 | encode | decode |
|---|---|---|---|---|
| protobuf | 165 B | 176 B | 112 ns / 1 alloc | 153 ns / 4 allocs |
| 手写紧凑格式 | 162 B | 173 B | 90 ns / 2 allocs | — |

protobuf 的字段 tag 只多 1.9%,换来加字段不破坏旧客户端、跨语言 IDL 和后续
gRPC 复用。

## 拉历史

历史查询走同一条长连接(`CMD_HISTORY`),不开单独的 HTTP 入口:打开会话之前
必然已经有一条认证过的连接,而单独开入口要重做一遍认证,客户端还要多付一次
TCP/TLS 握手。

```
C→S  CMD_HISTORY       HistoryRequest{conv, direction, seq, limit}
S→C  CMD_HISTORY_RESULT HistoryResult{msgs[], has_more}      (帧头 Seq 与请求一致)
```

`uid` 不在请求里:网关从连接上取,不接受客户端自报 —— 历史是用户数据,
自报等于没有权限。权限判定在 `history.Service`(单聊要求是双方之一,群聊
要求当前在群),网关只负责把 `PermissionDenied` 翻成 `FORBIDDEN`。

**响应会被截两次**。`limit` 管条数(默认 50,上限 200),网关还会按帧预算
再截一次字节:默认 `MaxPayload` 是 64KB,一页 200 条大 body 会超。客户端看到
`has_more` 就继续翻,别假设「要多少给多少」。

两个方向都支持:

| direction | seq | 用途 |
|---|---|---|
| `BACKWARD`(默认) | 0 = 从最新开始 | 往上翻历史 |
| `FORWARD` | 0 = 从最旧开始 | 补齐断线期间的缺口 |

`msgs` 一律升序,与方向无关 —— 客户端只有一套渲染顺序,不必为两个方向各写一遍。

单条消息就撑满整帧时返回 `INTERNAL` 而不是空页:空页会让客户端拿同一个锚点
无限重试。

## 下行推送

`GatewayPushService` 是本进程对内的 gRPC 接口(`push.proto`),由一个独立端口
服务,不与长连接端口复用:长连接要过 L4、扛并发连接,推送只服务集群内的
pusher,两者的限流与超时策略完全不同。

```
PushRequest{msg: Push, uids: []int64, device: string} → PushResponse{delivered, failed, offline}
```

实现只有一条关键路径:按 uid 查 `Registry.Sessions`,把命中的连接收齐,调
**一次** `gwx.Broadcast`(它按 codec 分组,整组只编码一次)。

三个刻意的取舍:

- **按 uid 不按 sid**。presence 里的 sid 是注册那一刻的快照,连接断了 TTL 还在
  兜底,直投会打到死会话上。`Registry` 是实时视图。
- **批量**。一条群消息几百个收件人;一次 RPC 一个 uid 的话,RPC 次数和消息体的
  重复序列化都不堪。响应只给三个计数,不给逐 uid 结果。
- **单条连接写失败不升级成 RPC 错误**。推送是尽力而为,可靠投递靠 `(conv, seq)`
  落库 + 客户端重连拉历史。所以 `failed` 不是「重试」的信号,只是观测。

`offline` 同理:它统计「presence 说在本机、`Registry` 里没有」的 uid 数,是脏
数据信号,不是「用户不在线」的判据。

关停时先 `GracefulStop` 推送端口再排空长连接,免得排空期间每次推送都被记成
`offline`。

## 当前边界

- 没有**消息速率**限流;连接数配额已有(未认证全局/每 IP、已认证全局/每 uid/每 IP,
  `MaxUnauth*` / `MaxAuthed*`),超限拒绝计入 `gateway_authed_rejected_total`。
- ingress 的 Kafka/NATS 只做了编译级 + 派发逻辑单测,没有端到端集成测试。

## 在线状态

认证成功时把 `(uid, sid) → gateway_addr` 写进 Redis(`presence` 包),
连接关闭时删除。这是 pusher 做路由的唯一依据,细节见仓库根 README 的
「在线状态」一节。

两处刻意的容错:

- `Register` 失败**不让认证失败**。在线状态是推送路由,不是访问控制 ——
  Redis 抖动时把用户挡在门外,比「推送暂时找不到他、消息仍在 seq 里」严重。
- 注销放在 `OnClose` 而不是 `OnDeauthed`。后者只表示身份被撤销,连接可能
  还在收帧。

## 配置

见 `cmd/gateway/config.example.json`。`auth_service.addr` 与 `tokens` 至少配置
一个:前者走认证服务,后者是开发用的静态表;两个都配或都不配都是启动错误。
`redis.addr` 为空则不启用在线状态(网关仍收发,只是推送找不到它);
配了 `redis` 就必须配 `gateway_addr`,且必须是对外可达地址。

`tls` 整段为空时明文监听,启动会打一条 WARN —— **只允许用于开发联调**。
`profile=prod` 时缺 TLS 配置直接拒绝启动(不是 WARN)。
生产必须配齐 `cert_file` / `key_file`,理由见上面「TLS」一节。

## 测试

`gateway/gateway_test.go` 用 gwx 的 `gatewaytest` 内存引擎驱动,走的是与线上
相同的公开契约(OnOpen / OnFrame 串行 / OnClose 恰好一次),不监听 socket。
覆盖:未认证拒绝、认证失败保持连接、协议版本超限、发送拿到 seq、dup 标志、
超时关连接、畸形 payload 不断连、Ping/Pong、顶号、多端不互踢、重认证拒绝、
统计计数。

`gateway/presence_test.go` 用 fake presence 验证钩子:认证即注册、关闭即注销、
未认证连接不产生注销、注册失败不阻断认证与发送、多端各自一条。

`gateway/tls_test.go` 走**真 socket**——内存引擎不经过 `std` 的监听器,
而 TLS 是包在那一层的,内存引擎看不到它。三条:TLS 上的裸帧认证+发送、
明文连 TLS 端口拿不到响应、wss 握手后能认证。客户端侧自己实现了「WS message
→ 字节流」的拼接,和服务端 `wsstream` 对称:只调库的话,断言证明的是库,
不是协议。
