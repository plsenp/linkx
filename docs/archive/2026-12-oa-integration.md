# OA 接入(阶段二)改动清单

> 状态:**2a 已实现;2b CardAction/webhook、2c 批量成员同步待实施**。
> 2a(`UpdateCardState` + `CardUpdate` + `kind="card_update"`)已落地
> (`internal/ingress/service.go`、`internal/ingress/card_update.go`、
> `proto/linkx/msg/v1/card.proto`)。范围:**原地审批**(卡片动作上行 +
> 卡片状态下行 + 批量成员同步)。
> 阶段一「OA 发待办卡片 + 链接跳转 H5 审批 + 已读查询」**不改 IM 协议**,可直接用现有
> `SendAsService` + `Content.Card` + `ReadService`,不在本文范围。
> 依据:`oax/design.md` §5.1(IM 交互卡片)、§5.2(候选人抢占 + 卡片状态广播)、
> §6.2(岗位群/读扩散)、§2(审批完成经 Webhook 下发 ERP/CRM)。

---

## 0. 前提与边界

| 项 | 约定 |
|---|---|
| 对接目标 | linkx 是唯一目标 IM(imx 冻结) |
| OA 身份 | OA 是 linkx 的**服务调用方**,不是客户端:通过 gRPC + caller 令牌接入 |
| uid | linkx 全链路 `int64`;OA 需提供 numeric uid(numeric 列或映射表),**linkx 不改 uid 类型** |
| 业务校验 | linkx **不实现**审批规则、任职校验、抢占锁;这些全在 OA |
| 事件方向 | OA → IM 用 gRPC(公开 proto);IM → OA 用 **HTTP webhook**(签名 + 重试),不共享 Kafka/DB |
| seq 纪律 | 动作上行**不占 seq**;卡片状态更新**必须占 seq**(追加记录);批量成员变更不许每人一个 seq |

**先决条件(前置 PR,不属于本清单):**

1. ~~修复 `internal/gateway/handler.go` 的错误分类~~ → **已完成(IN-01,2026-12)**:
   确定性失败返回错误帧并保持连接,只有「可能已写」才回 TIMEOUT 并断连;
2. ~~`gateway` 记录/透传 `device`~~ → **已完成(IN-03,2026-12)**:device 已贯通
   到 ingress 的记录头(卡片动作本身不需要它);
3. 指标:卡片动作成功/失败/超时计数、webhook 失败计数(`internal/obs`)——
   **随阶段二实施**(本文新增的接口还没有对应指标)。

---

## 1. 契约总览

```
OA(oax) ──gRPC(public proto + sdk)──> linkx
  ① IngressService.SendAsService        发待办卡片(阶段一已有)
  ② IngressService.UpdateCardState      ★新增:写一条 card_update 追加入口
  ③ ConvService.SyncConvMembers         ★新增:组织架构驱动的成员全量对齐
  ④ ReadService.GetReads                查待办已读(已有)

OA <──HTTP webhook(签名+重试)── linkx
  ⑤ card.action                         用户点「同意/拒绝」→ 转发给 OA
  ⑥ (可选)card.state / delivery         状态变更/送达回执 → OA(阶段三)
```

**不采用**的方案及原因:

- ❌ OA 直接读 `kafka-seq`:耦合内部存储格式、拖入 franz-go、事件语义会随内部演进破裂;
- ❌ linkx 回调 OA 用 gRPC:OA 侧要维护 linkx 的 proto/鉴权,而 webhook 是 OA 生态的通用接入方式
  (ERP/CRM 后续复用同一套);
- ❌ 卡片状态"只推控制帧、不落流":离线/重连/归档后状态丢失,违背 `seq.md` I3 与历史一致性。

---

## 2. 协议改动(proto)

> 全部是**追加**:`oneof` 只能追加、枚举只能追加、新 RPC 不影响老客户端。
> 契约冻结后,字段编号不可改。

### 2.1 `proto/linkx/msg/v1/content.proto` — Card 扩展

```proto
message Card {
  string title       = 1;   // 现有
  string desc        = 2;   // 现有
  string url         = 3;   // 现有
  string thumb_url   = 4;   // 现有
  repeated CardAction actions = 5;  // 现有

  // ---- 阶段二追加 ----
  // schema 是卡片渲染契约的版本号,如 "oa.approval.v1"。
  // 老客户端不认识时降级为普通标题卡,不崩溃。
  string schema      = 6;
  // payload 是业务不透明载荷(OA 定义的结构化 JSON),IM 不解析。
  // 注意:它会进消息体 → Kafka → PG → 归档对象,大小受 64KB 帧上限约束,
  // 只放展示与动作所需的最小字段,不要塞完整审批单。
  bytes  payload     = 7;
  // card_id 是业务侧卡片实例标识,状态更新与幂等的锚点。可空(纯展示卡片)。
  string card_id     = 8;
  // revision 是卡片当前状态版本,单调递增;状态更新记录携带更大的 revision。
  // 客户端丢弃旧 revision,避免乱序导致状态回退。
  // 注意:字段 9 尚未加入;CardUpdate.revision 已实现,卡片本身暂不带 revision。
  int64  revision    = 9;
}

message CardAction {
  string text    = 1;  // 现有
  string url     = 2;  // 现有(LINK 时使用)
  string action  = 3;  // 现有:动作标识,OA 定义,如 "approve"/"reject"(空 = 纯链接)
  bytes  payload = 4;  // 现有:动作载荷,OA 不透明
}
```

> **注意**:现有 `CardAction` 已经有 `action=3` / `payload=4`,不要再按旧稿加
> `action_id=3` / `kind=4` —— 那会改已有字段的语义。用 `action` 非空表示
> CALLBACK,空表示 LINK 即可。`Card.revision=9` 尚未占用,可以新增。

### 2.2 `proto/linkx/msg/v1/card.proto`(新文件)— 状态更新记录

```proto
// CardUpdate 是 kind="card_update" 的消息体。
//
// 它是一条**追加记录**,不改写原卡片消息 —— 与 revoke 同一套哲学:
// 消息是"发生过的事实",卡片状态是"新的事实",用新 seq 表达。
message CardUpdate {
  int64  target_seq   = 1;  // 被更新的卡片消息 seq
  string card_id      = 2;  // 与卡片一致
  int64  revision     = 3;  // 必须 > 卡片当前 revision
  CardState state     = 4;
  bytes  payload      = 5;  // 增量/替换载荷(OA 定义)
  int64  updated_by   = 6;  // 触发人(审批人 uid,系统更新填 0)
  int64  updated_at_ms = 7;
}

enum CardState {
  CARD_STATE_UNSPECIFIED   = 0;
  CARD_STATE_PENDING       = 1;
  CARD_STATE_APPROVED      = 2;
  CARD_STATE_REJECTED      = 3;
  CARD_STATE_CLAIMED_BY_OTHER = 4;  // 候选人抢占失败:置灰「已由他人处理」
  CARD_STATE_INVALIDATED   = 5;     // 作废(被撤回/流程取消)
}
```

> 客户端看到 `kind="card_update"` 时:**不渲染气泡**,按 `target_seq` 找到卡片,
> `revision` 更大则就地更新;`revision` 更小直接丢弃。离线重连后拉历史同样适用。

### 2.3 `proto/linkx/gateway/v1/gateway.proto` — 客户端命令

```proto
// Cmd 追加(现有最大 29;26/27 已是 CMD_CONV_MEMBERS*)
CMD_CARD_ACTION        = 30;  // C→S CardActionRequest
CMD_CARD_ACTION_RESULT = 31;  // S→C CardActionResult

message CardActionRequest {
  string conv      = 1;
  int64  seq       = 2;      // 被点击的卡片消息 seq
  string card_id   = 3;
  string action_id = 4;      // CardAction.action(现有字段 3)
  string cmid      = 5;      // 幂等键:超时重发不得产生两次审批
  bytes  payload   = 6;      // 可选:表单类动作的附加数据(OA 必须校验)
}

message CardActionResult {
  CardState state  = 1;      // OA 返回的最新状态(客户端据此置灰/提示)
  string    msg    = 2;      // 可选展示文案;空则客户端用内置文案
}
```

- 失败(拒绝/超时)走现有 `CMD_ERROR` 帧,**不新增错误码**:
  - `ERROR_CODE_PRECONDITION(107)`:确定拒绝(已处理、状态不对、卡片已失效);
  - `ERROR_CODE_FORBIDDEN(106)`:无权限;
  - `ERROR_CODE_TIMEOUT(101)`:OA 超时/不可用,**可重试**;
  - `ERROR_CODE_BAD_REQUEST(100)`:参数不合法。
- **失败不断连接**(与 REVOKE/READ 一致):卡片动作不占 seq,不影响后续消息的 ack 顺序。

### 2.4 `proto/linkx/ingress/v1/ingress.proto` — 服务端 RPC

```proto
service IngressService {
  // ... 现有 Send / Revoke / AdminRevoke / SendAsService ...

  // CardAction 由网关调用:用户点击卡片动作,转发给业务回调。
  // uid 由网关从连接取,不接受客户端自报。
  // 不占 seq、不进消息流;失败语义见下。
  rpc CardAction(CardActionRequest) returns (CardActionReply);

  // UpdateCardState 由业务调用方(OA)调用:追加一条 kind="card_update" 记录。
  // 调用方必须以服务身份通过 caller 鉴权,content 白名单需含 "card_update"。
  rpc UpdateCardState(UpdateCardStateRequest) returns (UpdateCardStateResponse);
}

message CardActionRequest {
  int64  uid       = 1;  // 网关填
  string device    = 2;
  string conv      = 3;
  int64  seq       = 4;
  string card_id   = 5;
  string action_id = 6;
  string cmid      = 7;
  bytes  payload   = 8;
}

message CardActionReply {
  oneof result {
    CardActionOK    ok    = 1;
    BusiError       error = 2;  // 确定拒绝(正常返回,不是 gRPC error)
  }
}
message CardActionOK {
  CardState state = 1;
  string    msg   = 2;
}

message UpdateCardStateRequest {
  string conv       = 1;
  int64  target_seq = 2;
  string card_id    = 3;
  int64  revision   = 4;
  CardState state   = 5;
  bytes  payload    = 6;
  int64  updated_by = 7;
  string cmid       = 8;  // 幂等键(OA 生成,重试必须相同)
}
message UpdateCardStateResponse {
  oneof result {
    SendAck ok    = 1;  // 复用:返回这条 card_update 的 seq
    BusiError error = 2;
  }
}
```

**校验规则(`UpdateCardState`,服务端实际):**

1. `target_seq` 必须存在、kind 为空(用户消息)、且是 `Content.Card`;
   请求带了 `card_id` 时还必须与卡片一致;否则 `CONTENT_REJECTED` / 目标不存在;
2. **`revision` 不由 linkx 校验** —— linkx 没有卡片状态表,权威版本归业务系统;
   OA 保证单调,客户端按「`revision` 更大才应用」兜底;
3. 归属由 `Service.UpdateCardState` 按 caller uid 校验(只能更新自己发的卡片,
   或由被授权的服务调用);caller 白名单需含 `card_update`;
4. 写流:构造 `msgv1.CardUpdate` → `deliver.KindCardUpdate` → 与 `SendAsService`
   相同的投递路径(**占 seq**)。

### 2.5 `proto/linkx/conv/v1/conv.proto` — 成员同步

```proto
service ConvService {
  // ... 现有 ...
  // SyncConvMembers 把会话成员全量对齐到 uids。
  // 与逐条 AddMember/RemoveMember 的区别:一个事务、幂等、可静默(不产生成员事件),
  // 用于组织架构驱动的群成员同步(千人部门一次同步)。
  rpc SyncConvMembers(SyncConvMembersRequest) returns (SyncConvMembersReply);
}

message SyncConvMembersRequest {
  string conv_id   = 1;
  int64  actor_uid = 2;
  // revision 由调用方(OA)单调递增。旧 revision 必须被拒绝:组织变更事件可能乱序。
  int64  revision  = 3;
  repeated int64 uids = 4;   // 期望的成员全集(单次上限 5000)
  // silent=true 时不产生 MEMBER_JOINED/LEFT 事件(时间线不刷屏);
  // 只落成员状态。默认 false。
  bool   silent    = 5;
  bool   dry_run   = 6;      // 只返回差集,不写
}
message SyncConvMembersReply {
  int32 added   = 1;
  int32 removed = 2;
  // 服务端接受的最新 revision(客户端可据此判断是否被拒)。
  int64 revision_applied = 3;
}
```

---

## 3. 卡片动作链路(新)

### 3.1 时序

```
客户端 [同意]
  │ CMD_CARD_ACTION{conv,seq,card_id,action_id,cmid}
  ▼
gateway.handleCardAction
  │  uid = c.UID();  参数校验(空串/长度); 超时 card_timeout(默认 2s)
  ▼
ingress.Service.CardAction
  │  ① 幂等:Redis SETNX "card:act:{uid}:{cmid}" 60s,存结果;命中直接回放
  │  ② 目标校验:LoadTarget(conv,seq) 存在、kind==""、Card.card_id 匹配
  │  ③ 限流:per-caller QPS + per-uid 每秒动作数
  │  ④ 回调 OA:POST {webhook_url}
  │      headers: X-Linkx-Signature: sha256=HMAC(secret, ts + "." + body)
  │               X-Linkx-Timestamp: unix_ms
  │      body: {event_id(cmid), type:"card.action", conv, seq, card_id,
  │             action_id, uid, payload, ts}
  │      超时 1.5s(动作超时与网关 5s send_timeout 解耦)
  ▼
OA 校验(必修):该 uid 是否合法 assignee/任职、卡片状态、抢占锁
  │  返回 {result: ok|already|forbidden|invalid, state}
  ▼
ingress 回 CardActionReply
  │  ok        → 客户端合适的 UI(已处理/置灰)
  │  already   → PRECONDITION + 最新 state
  │  超时/5xx  → TIMEOUT(可重试)
  │  4xx       → FORBIDDEN / BAD_REQUEST(不可重试)
  ▼
gateway 回 CMD_CARD_ACTION_RESULT / CMD_ERROR(不断连)
```

### 3.2 幂等边界(必须写进 OA 契约)

- linkx 侧:cmid 的短时幂等缓存(60s)+ 结果回放;缓存 miss 时透传;
- **最终幂等在 OA**:OA 必须按 `(card_id, action_id, uid)` 或 `event_id=cmid` 幂等;
  候选人抢占用 OA 的 DB 条件更新/分布式锁,linkx 不参与;
- 动作**不落消息表、不占 seq**;想留审计就在 OA 落,或用 webhook 的 `event_id` 对齐。

### 3.3 安全

- 卡片按钮的 `payload` 全部由客户端提交 → **OA 不得信任**:结论、审批人、任职一律由 OA 侧查;
- `action_id` 只表示"点了哪个按钮",不携带"通过/拒绝"的最终语义(避免伪造结论);
- linkx 不校验审批权限(它不知道组织模型),只保证 uid 来自已认证连接;
- webhook 必须 HMAC 签名 + 时间戳(防重放窗口 5 分钟)+ OA 侧校验;

---

## 4. 卡片状态更新链路(新)

```
OA ──UpdateCardState{conv,target_seq,card_id,revision,state}──> ingress
  → 校验(见 §2.4)→ 构造 CardUpdate 记录(kind="card_update")
  → deliver(占 seq)→ raw → sequencer → kafka-seq
  → store 落 conv_msg;history 可查;pusher 推给会话收件人
  → 客户端:按 target_seq+revision 就地更新(不渲染气泡)
```

**为什么是追加记录而不是控制帧:**

1. 推送本身就是实时的:走 kafka-seq 的消息会立刻被 pusher 推给在线用户,不需要另一条快速通道;
2. 离线/重连/换端:历史里能查到 `card_update`,状态可重建;
3. 归档/导出:状态演进作为事实被完整保留;
4. seq 纪律:`seq.md` I3 要求会话内记录不旁路。

**与撤回的关系:**

- `kind != ""` 的记录被现有 revoke 规则拒绝撤回 —— `card_update` 自动受保护,无需改规则;
- 卡片作废用 `state=INVALIDATED`,不要撤回原卡片(撤回后时间线缺一条,客户端无法渲染"已作废"卡片);
- 若卡片消息本身被 `AdminRevoke`(审核场景),客户端按 `kind=revoke` 删除整条卡片及其 update。

**实现要点(改动最小化):**

- `deliver.KindCardUpdate = "card_update"`(加一个常量);
- `seqmsg.Parse` 已透传 kind,store/history/pusher 无需改;
- pusher 的 recipients 对 p2p(卡片在 bot 私聊)与群会话天然正确,无需改;
- `ingress` 侧新 RPC 内部复用 `deliverContent` 的投递路径(不能复用 `SendAsService` 的
  content 白名单,否则调用方能伪造任意 kind —— kind 必须由服务端设置)。

---

## 5. 批量成员同步(新)

**触发场景**:组织架构(部门/岗位)变化 → 业务群成员同步。OA 每加一人,现有 `AddMember` 会:

- 写一条 `conv_member` + **一条 outbox 事件** → 一个 seq + 一次全群推送;
- 1000 人的部门首次建群 → 1000 个 seq、1000 条时间线事件、1000 次推送扇出(relay 单 goroutine,
  还会堵住其他会话的事件投递)。

`SyncConvMembers` 的实现要求:

1. 单事务:差集删/增;`revision` 单调,旧 revision 返回 `FailedPrecondition`;
2. `silent=true` 时**不写 outbox 事件**(时间线不刷成员进出);需要审计则写一条
   `MEMBERS_SYNCED` 事件(新枚举值,客户端忽略未知枚举 → 已约定);
3. 单次 `uids` 上限 5000,超限 `InvalidArgument`(调用方分批);
4. 大群 `ActiveMembers` 缓存(pusher 的 membercache)通过 conv_event 失效;`silent` 模式下
   需要**显式失效**(加一个 `InvalidateMembers` 的内部通知,或在事件里带 `silent` 让 pusher 照样失效);
5. 可选 `dry_run` 返回差集,便于 OA 对账。

---

## 6. 代码改动清单(文件级)

### 6.1 proto / 生成

| 文件 | 改动 |
|---|---|
| `proto/linkx/msg/v1/content.proto` | Card 已有 schema/payload/card_id,只需追加 `revision=9`;CardAction 已有 `action`/`payload`,**不追加** |
| `proto/linkx/msg/v1/card.proto` | **已实现**:`CardUpdate`、`CardState` |
| `proto/linkx/gateway/v1/gateway.proto` | 待实施:`CMD_CARD_ACTION=30`、`CMD_CARD_ACTION_RESULT=31`、两个 message |
| `proto/linkx/ingress/v1/ingress.proto` | `UpdateCardState` **已实现**;`CardAction` 待实施 |
| `proto/linkx/conv/v1/conv.proto` | 待实施:`SyncConvMembers` RPC + message |
| `proto/README.md` | 补新文件与新命令 |

> 生成:`make proto`。**完成后再冻结**,之后字段只能追加。

### 6.2 gateway

| 文件 | 改动 |
|---|---|
| `internal/gateway/protocol.go` | 新 Cmd 常量 |
| `internal/gateway/handler.go` | `OnMessage` 分发 `CmdCardAction`;`HandlerConfig` 加 `Cards CardActions`;`handleSend` 错误分类修复(前置 PR) |
| `internal/gateway/card.go`(新) | `handleCardAction`:参数校验、uid 取自连接、gRPC 错误映射(`replyGRPCError` 的映射规则复用) |
| `internal/gateway/server.go` | `Config` 透传 `Cards`;`card_timeout` 默认 2s |
| `internal/clients/ingressclient/client.go` | 实现 `CardAction`(加到 gateway 的窄接口) |
| `gateway/*_test.go` | 单测:未认证/参数错/业务拒绝/超时不断连/`result.state` 透传 |

### 6.3 ingress

| 文件 | 改动 |
|---|---|
| `internal/ingress/card_action.go`(新) | `CardAction`:幂等缓存、目标校验(复用 `TargetLoader`)、限流、调用 webhook、结果映射 |
| `internal/ingress/card_update.go`(已实现) | `UpdateCardState`:校验目标卡片、构造 `CardUpdate`、走 `deliver`(服务端设置 kind) |
| `internal/ingress/service.go` | `Service` 增加 `cards`/`cardStore`/`webhook` 依赖与两个入口 |
| `internal/ingress/ids.go`(新,可选) | cmid 长度/字符集上限(当前网关只校验非空) |
| `ingress/*_test.go` | 表驱动:目标不存在/kind 非用户消息/card_id 不匹配/revision 回退/重试幂等/webhook 超时映射 |

### 6.4 internal(新增基础设施)

| 文件 | 改动 |
|---|---|
| `internal/webhook/client.go`(新) | 签名(`HMAC-SHA256` + timestamp)、超时、重试策略(动作链路同步,**不重试**,由客户端重试;异步事件走阶段三)、错误分类(超时/5xx=可重试,4xx=拒绝) |
| `internal/caller/caller.go` | `Entry` 增加 `Webhook{URL, Secret}`、`Quota{QPS, Daily}`;`ValidateInbound` 校验(URL 必须是 https 或显式允许 http) |
| `internal/obs`(前置) | 指标:动作成功/拒绝/超时、webhook 失败、限流命中 |

### 6.5 conv / convclient

| 文件 | 改动 |
|---|---|
| `internal/conv/service.go` | `SyncConvMembers`:权限(owner/admin)、revision 校验、差集、批量调用 store |
| `internal/conv/store.go` + `conv/queries/conv.sql` | 批量 upsert/软删(`unnest`)、`SyncRevision` 持久化(需要新表或 `conv.sync_revision` 列 + 下一号 migration) |
| `internal/conv/relay.go` | `silent` 模式下跳过 outbox(或写一条 MEMBERS_SYNCED) |
| `internal/clients/convclient/client.go` | 透传 `SyncConvMembers` |

### 6.6 装配与配置

| 文件 | 改动 |
|---|---|
| `internal/wire/entry.go` | 装配 `webhook.Client`、`CardActions`(core / ingress 共用同一份入口服务装配) |
| `internal/wire/config.go` | 新配置项:`card_action_timeout`、`webhook.*`、`quota.*`(两个入口进程共用) |
| `cmd/gateway/main.go` | `Cards` 依赖、`card_timeout` |
| `cmd/*/config.example.json` | 补新配置块 |
| 下一号 `migrations/00NN_conv_sync_revision.sql`(新) | 仅当 `SyncConvMembers` 需要持久化 revision 时 |

### 6.7 客户端 SDK 文档

- `sdk.md`:`CMD_CARD_ACTION` 的重试与幂等、`card_update` 的折叠规则(revision)、
  旧客户端遇到未知 Cmd/未知 state 的行为(忽略 + 降级渲染);
- `internal/gateway/README.md`:新命令、错误码语义、帧预算(动作结果很小,不需要裁剪)。

---

## 7. 风险与不做什么

| 风险 | 处置 |
|---|---|
| OA 把 linkx 当"审批引擎" | 明确边界:linkx 只做传输/排序/状态记录,规则与锁在 OA;不新增审批表 |
| 卡片 payload 塞太多(超帧) | 64KB 帧上限;`Content.Card.payload` 只放展示字段,详情靠 `url` 跳 H5 |
| 卡片动作被重放 | cmid 幂等 + OA 侧 `(card_id,action_id,uid)` 幂等 + webhook 时间戳窗口 |
| 批量同步事件风暴 | `silent=true` 不产生成员事件;单次 5000 上限;分片 |
| 状态回退/乱序 | `revision` 单调 + 客户端丢弃旧 revision |
| linkx 不认识 OA 的任职模型 | 动作只携带 uid;任职/身份由 OA 在回调里按 `(uid, card_id)` 解析,卡片 `payload` 带 `target_employment_id` 只用于展示 |

**不做**:消息编辑、卡片模板引擎、通用 open platform/bot 注册中心、linkx 内审批流、
让 OA 直连 Kafka/PG。

---

## 8. 测试与验收(阶段二 e2e)

1. 两个候选人 A/B 同时点「同意」:一人成功、另一人得到"已由他人处理",后者卡片置灰;
2. 同一 cmid 重发(客户端超时重试):OA 只收到一次动作,客户端拿到同一结果;
3. OA webhook 超时/5xx:客户端收到 TIMEOUT(可重试),**连接不被断开**,后续消息正常;
4. OA 返回 4xx/forbidden:客户端收到 FORBIDDEN,不重试;
5. 离线用户重连:拉历史能看到原卡片 + `card_update`,`revision` 取最大,最终状态正确;
6. 卡片所在 conv 为群:所有成员都能拉到状态更新;非成员拉历史被拒;
7. `UpdateCardState` 的 revision 回退:被拒绝,不写流;
8. 卡片被 `AdminRevoke` 后再点动作:PRECONDITION(目标不存在/已撤回);
9. `SyncConvMembers` 同步 1000 人:耗时可接受、不产生 1000 条时间线事件、成员缓存正确失效;
10. 限流:OA 超过 QPS 配额时收到明确的拒绝码,不拖垮网关。

---

## 9. 分阶段与工作量(1 人,不含客户端改造)

| 阶段 | 内容 | 预估 |
|---|---|---|
| 2a ✅ | 协议冻结 + proto 生成 + `UpdateCardState`(状态下行,客户端折叠)；指标随 2b 补 | 3–4 天 |
| 2b | `CMD_CARD_ACTION` + `internal/webhook` + 幂等/限流 + 错误映射 | 4–5 天 |
| 2c | `SyncConvMembers`(批量 + silent + revision)+ 下一号 migration | 3–4 天 |
| 2d | webhook 异步事件/ERP 复用(阶段三) | 5 天 |

依赖顺序:2a 可独立上线(OA 先能更新卡片状态);2b 需要 OA 回调契约就绪;2c 可并行。
