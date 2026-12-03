# linkx 客户端能力完善计划

> 状态:**已完成(2026-11-26),保留为实施记录**。L1–L11 全部落地;
> P5 Web/WASM 仅完成评估、未实施(见 [`web-wasm.md`](web-wasm.md))。
> 本文不再是"待评审计划";后续能力变化以代码与 [`sdk.md`](sdk.md) 为准。
> 背景:oax 要做员工端(类钉钉)。结论是**先补 linkx**,而不是在 oax 里造一套临时的
> IM 代理;否则 linkx 补完之后 oax 那层全部作废。
> 关联:[`sdk.md`](sdk.md)(SDK 总设计)、[`oa-integration.md`](oa-integration.md)(阶段二)。
> 目标文档:`oax/docs/linkx-client-v0-design.md`(接入方案,待本计划完成后修订)。

## 0.0 实施进度(2026-11-26)

| 项 | 状态 | 落点 |
|---|---|---|
| **L1** 控制协议 | ✅ 完成 | `core/control.rs`(Request 17–25 / Event 12–20)、`client.rs`(门面 + 帧处理)、`ffi.rs`、`dart control.dart`;新增 Rust 契约用例与 Dart 事件解码 |
| **L2** sync 回灌 | ✅ 完成 | `Request::SyncStateLoaded` → `Sync::restore_cursor/restore_tombstone/restore_pending`;回灌后只补增量(有测试) |
| **L4** 群资料/成员 | ✅ 完成 | `migrations/0003`(直接改建表语句,不做 ALTER)、`ConvService.UpdateConvInfo/ListMembers`、`Dialogs` 带 name/avatar/member_count/owner、`CMD_CONV_MEMBERS`(26/27) |
| **L5** 用户资料 | ✅ 完成 | `migrations/0013_user_profile`、`ProfileService`(Upsert/BatchGet)、`CMD_PROFILES`(28/29)、core/ingress 装配与 caller 示例 |
| **L6** Dart 编解码 | ✅ 完成 | `LinkxContent.image/file/card` + `decode()`,未知类型返回 `UnknownContent`;当时新增 15 条 content 测试(Dart 总测试现为 52 条) |
| **L3** 消息库 | ✅ 完成 | native 壳 `store.rs`(rusqlite/bundled,单文件 SQLite);core 交付时发 `StoreCmd::UpsertMsgs`;查询/统计/清理走 Request 26/27/28(Event 21/22/23);C ABI 配置 `store.path`;Dart 请求/事件封装 |
| **L7** 媒体上传封装 | ✅ 完成(2026-11-26) | `sdk/dart/lib/src/media.dart`:`LinkxMedia`(上传/下载/URL 解析,prefix 可配默认 `/v1/media`) |
| **L8** 已读回执 | ✅ 完成(2026-11-26) | core:`Effect::ReadReceipt` → `ClientEvent::ReadReceipt` → 控制协议 Event 18(加 `ts`);不再混进 Deliver;契约 spec 按条数断言 |
| **L9** @ 提醒 | ✅ 完成(2026-11-26) | Dart `LinkxContentData.mentions(uid)` 扩展(纯客户端判定,免打扰策略留在宿主) |
| **L10** 离线触达 | ✅ 完成(2026-11-26) | `proto/linkx/offline/v1`:OfflineEvent;pusher 在收件人离线时发 NATS 事件(`linkx.push.offline`);preview/@/sender 字段;`pusher_offline_events_total` |
| **L11** 冷数据导出 | ✅ 完成(2026-11-26) | 控制协议 Request 29 `ExportGet`(Rust+Dart);Dart `LinkxExport`(建任务/轮询/下载解析/410 处理);`Tool` probe 真实网关联调 |
| **P5 Web/WASM** | 📋 评估完成(未实施) | `docs/web-wasm.md`:core 已可编译 wasm32,网关已支持 wss;剩余为 wasm 壳+JS 胶水(≈2 周) |

验证命令(本轮全绿):

```sh
go build ./... && go vet ./...
go test ./internal/gateway/ ./internal/conv/ ./internal/read/ ./internal/profile/ ./cmd/gateway/
cd sdk/rust && cargo test
cd sdk/dart && dart test
```

**e2e 联调(2026-11-26,形态 A 真实网关)**:

- `./bin/e2e` 标准套件 52 条全过(无回归);
- `./bin/e2e -s1` 16 条全过:建群带名、Dialogs 群名、改名权限、
  `CMD_CONV_MEMBERS`(成员/群资料/非成员拒绝)、`CMD_PROFILES`(批量/未知 uid/
  空请求)、参数校验与 NOT_FOUND;
- `sdk/dart/tool/s4_export_probe.dart`(S4,真实网关 + 归档器):客户端协议建群
  → 建导出任务(task_id)→ 轮询到 READY(冷区空 rows=0、无下载地址)→
  `ExportGet` 回查一致 → 不存在的任务被网关拒(code=9);
- `./bin/e2e -offline`(S3,9 条):bob 离线 → alice 发 @bob 文本 → NATS 收到
  `OfflineEvent`(uid/conv/seq/preview/mention/sender/ts/count 全对);bob 上线
  后再发 → 无事件;撤回(revoke)不产生触达;
- Dart SDK 对真实网关(`sdk/dart/tool/real_gateway_probe.dart --store ...`):
  AUTH → Send → Delivered → 本地 SQLite 落盘 → `QueryMessages` 命中 cmid →
  `LocalStats` → `ClearLocal` 清空,全通。联调中发现并修复两个缺口:
  `ConvOpCreate` 没有 name 字段(客户端建群无法带名);推送不带 cmid
  (核心现在用 SendAck 的 `(conv,seq)` 给随后到达的 Deliver 补 cmid)。

**S2 联调(2026-11-26,e2e 形态 A)**:

- `sdk/dart/tool/s2_probe.dart` 连真实网关 + media 服务,10 条断言全过:
  上传 1x1 PNG → 返回 `/v1/media/...` → 下载字节一致;alice/bob 单聊订阅;
  alice 发 @bob 文本 → bob 解出 mention;bob 标已读 → alice 收到
  `ReadReceiptEvent`(readerUid/lastSeq/ts);alice 发图片消息 → bob 解出 url。

## 0. 结论:缺口集中在四层

| 层 | 现状 | 缺什么 |
|---|---|---|
| **gateway 协议** | 命令齐全:`CMD_HISTORY / READ / DIALOGS / CONV_OP / EXPORT` 全部实现 | 只缺"群资料/成员列表/用户资料"的命令(这些服务端 RPC 也没有) |
| **Rust core** | 只消费 `AUTH_OK / SEND_ACK / ERROR / PUSH / KICK / HISTORY_RESULT` | **`READ_ACK`、`READ_QUERY_RESULT`、`DIALOGS_RESULT`、`CONV_OP_RESULT`、`EXPORT_*` 全没处理**;控制协议缺对应 Request;缺 sync 状态回灌入口 |
| **C ABI / Dart** | `new/post/next_reply/wait_reply/free` 五个核心函数 + 收发 | 上层能力没暴露;Dart 只编解码 text |
| **服务端** | 消息、推送、历史、归档、已读、在线、群管理都有 | **群资料(名称/头像/公告)、群成员列表、用户资料**是真空缺 |

一句话:**把 gateway 已有的命令在 SDK 里打通 + 补三块服务端模型**,
客户端就能直连 linkx,oax 只做业务接入。

## 1. 能力矩阵

> **计划时快照（2026-11-26）**：下表是开工前的缺口清单，不是当前状态。
> L1–L11 完成后，当前能力以 §0.0 与代码为准；下表保留作实施记录。

图例:✅ 已实现 / 🟡 部分 / ❌ 缺

| 能力 | gateway | Rust core | C ABI | Dart | 服务端 | 结论 |
|---|---|---|---|---|---|---|
| 连接/认证/心跳/重连 | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| 发文本、收推送、ack | ✅ | ✅ | ✅ | ✅ | ✅ | — |
| 撤回(发出) | ✅ | ✅ | ✅ | ✅ | ✅ | UI 另说 |
| 已读上报 | ✅ | ❌ | ❌ | ❌ | ✅ | **L1** |
| 已读查询 | ✅ | ❌ | ❌ | ❌ | ✅ | **L1** |
| 历史(上翻/主动拉) | ✅ | ❌(只内部补拉) | ❌ | ❌ | ✅ | **L1** |
| 会话列表(群) | ✅ | ❌ | ❌ | ❌ | ✅ | **L1** |
| 建群/加人/踢人/解散 | ✅ | ❌ | ❌ | ❌ | ✅ | **L1** |
| 冷数据导出 | ✅ | ❌ | ❌ | ❌ | ✅ | L11 |
| sync 状态回灌(启动恢复) | — | ❌ | ❌ | ❌ | — | **L2** |
| 群成员列表 | ❌ | ❌ | ❌ | ❌ | ❌(仅 Admin) | **L4** |
| 群资料(名称/头像/公告) | ❌ | ❌ | ❌ | ❌ | ❌(表无字段) | **L4** |
| 用户资料(昵称/头像) | — | — | — | — | ❌(无表) | **L5** |
| 图片/文件/卡片编解码 | ✅ | 透传字节 | 透传 | ❌(仅 text) | ✅ | **L6** |
| 媒体上传/下载客户端 | — | — | — | ❌ | ✅(HTTP) | **L7** |
| 已读回执推送 | ✅ | ❌(未消费) | ❌ | ❌ | ✅ | L8 |
| @ 强提醒 | 🟡(字段有) | 🟡 | 🟡 | 🟡 | ❌(无判定) | L9 |
| 离线推送 | ❌ | — | — | — | ❌ | **L10** |
| 本地消息库/搜索 | — | ❌(P4) | ❌ | ❌ | — | L3 |
| Web/WASM | — | ❌(P5) | — | — | — | 不在本期 |

## 2. 缺口清单

### L1 控制协议补全(核心)

gateway 的命令都在,`core` 与 `dart` 只是没消费。分三块:

**(a) 协议编号(冻结)**

现有:Request 已用 1–6、8–13、15、16(7、14 留空);Reply 已用 1–8;
Event 已用 1–11。新增一律**追加**,不复用空号以外的编号。

```protobuf
// Request 追加(宿主 → 内核)
HistoryRequest   history            = 17;  // conv, direction, seq, limit, req_id
MarkReadRequest  mark_read          = 18;  // conv, seq
ReadQueryRequest read_query         = 19;  // conv, uids
DialogsRequest   dialogs            = 20;
ConvOpRequest    conv_op            = 21;  // 原样透传 gateway 的 ConvOpRequest 字节
ExportRequest    export             = 22;  // conv, direction, seq, limit, req_id
SyncStateLoaded  sync_state_loaded  = 23;  // cursors / tombstones / pending
MembersRequest   members            = 24;  // conv, req_id
ProfilesRequest  profiles           = 25;  // uids, req_id
QueryMessagesReq query_messages     = 26;  // 本地消息查询(L3)
LocalStatsReq    local_stats        = 27;  // 本地统计(L3)
ClearLocalReq    clear_local        = 28;  // 清理本地库(L3)

// Event 追加(内核 → 宿主);注意结果都走 Event,与现有业务事件一致
HistoryPage      history_page       = 12;  // req_id, conv, records[], has_more, older
ReadAcked        read_acked         = 13;  // conv, last_seq
ReadQueryResult  read_query_result  = 14;  // reads[]
DialogsPage      dialogs_page       = 15;  // dialogs[]
ConvOpDone       conv_op_done       = 16;  // req_id, ok, code, msg
ExportResult     export_result      = 17;  // req_id, ok, payload
ReadReceiptEvt   read_receipt       = 18;  // conv, reader_uid, last_seq
MembersPage      members_page       = 19;  // req_id, conv, members[]
ProfilesPage     profiles_page      = 20;  // req_id, profiles[]
MessageQueryPage query_page         = 21;  // req_id, records[], next_cursor
LocalStatsResult local_stats_result = 22;
ClearedResult    cleared_result     = 23;
```

- 历史页/导出/查询结果**不回灌内核状态机**(那是"用户看更早的消息",不是补缺口),
  只作为事件交给宿主;
- 群成员/用户资料是低频只读查询,同样不进状态机;
- `ConvOp` 的结果只做成功/失败回执,真正的状态变化靠 `conv_event` 推送。

**(c) core 侧处理**

- 新增 `Cmd::SendFrame` 的命令发送(seq 关联,与 CMD_HISTORY 同一套 `inflight` 机制);
- 新增 `match` 分支解码结果 → `ClientEvent`;
- `CMD_READ_ACK` 要**同时更新本地已读水位**(ReadAck.last_seq 可能大于请求值:多端已读更靠前);
- `CMD_CONV_OP_RESULT` 只需 `req_id → ok` 映射(失败走 `CMD_ERROR`)。

**验收**:Rust 侧契约用例(内存驱动)覆盖每个命令的成功/失败/超时;Dart 假网关端到端
新增 4 条;存量 21 条不回归。

**工作量**:core 2–2.5 天,C ABI + Dart 1.5 天,测试 1 天。

### L2 sync 状态回灌(启动恢复)

**问题**:内核游标只在内存(`sync.rs` 的 `restore_cursor/restore_pending` 只有 Rust API),
控制协议与 C ABI 无入口。不回灌的后果:客户端订阅任何会话后,第一条推送到达即被判为
缺口,内核从 seq 0 全量补拉 —— 大群直接拖垮首屏。

**设计**(Sans-I/O 不变,持久化仍归宿主):

```protobuf
// Request 追加
SyncStateLoadedRequest sync_state_loaded = 23;
message SyncStateLoadedRequest {
  repeated Cursor   cursors   = 1;  // conv, last_seq, max_seq
  repeated Tombstone tombstones = 2; // conv, target_seq, revoke_seq
  repeated Pending   pending   = 3;  // cmid, conv, content
}
```

- 宿主在 `Connect` 之前 post 一次(启动时从自己的 SQLite 读出来);
- 内核把它喂给 `Sync::restore_cursor/restore_tombstone/restore_pending`;
- `StoreResult` 回执**本期不做**(现有 `StoreCmd` 是 fire-and-forget,宿主写失败就下次全量重拉),
  等 P4 消息库落地再补。

**验收**:宿主先回灌 `last_seq=100`,网关推送 seq=102 → 内核只补拉 101–102,不回到 0;
契约用例模拟"回灌 → 推送跳号 → 只发一页 HISTORY 请求"。

**工作量**:core 0.5 天,C ABI/Dart 0.5 天,测试 0.5 天。

### L3 消息库(SDK 内做,决策已定 2026-11-26)

**决策**:按 `sdk.md` 的 P4 提前实现,**放在 native 壳(Rust + SQLite)**,不放宿主。

理由:桌面/移动/未来原生壳共用一套;宿主(Flutter)只做 UI 与状态,不碰 SQL。
代价是 SQLite 交叉编译与迁移管理。

**设计**:

- `sdk/rust/crates/native/src/store/`(新):`rusqlite`(bundled feature,免系统依赖)
  - `sync.db`:游标 / 墓碑 / 待发送(与现有 `StoreCmd` 对齐)
  - `messages.db`:消息 + 索引
- core 交付消息时发 `StoreCmd::UpsertMsgs`(现在只发 PersistCursor/PersistTombstone/RemovePending);
- native 壳收到 StoreCmd 后同步写库;写失败回 `StoreResult`(本期补上回执,便于宿主告警);
- 查询/统计/清理走控制协议(Request 26/27/28),native 壳执行后回 Event 21/22/23;
- `sdk.md` 的 P4 表更新为"已提前到 S1 实施"。

**schema(v1)**:

```sql
CREATE TABLE msg (
  conv   TEXT NOT NULL,
  seq    INTEGER NOT NULL,
  ts     INTEGER NOT NULL,
  sender INTEGER NOT NULL,
  kind   TEXT NOT NULL DEFAULT '',
  cmid   TEXT NOT NULL DEFAULT '',
  body   BLOB NOT NULL,
  PRIMARY KEY (conv, seq)
);
CREATE INDEX msg_ts ON msg(conv, ts);
CREATE INDEX msg_cmid ON msg(cmid) WHERE cmid <> '';

CREATE TABLE conv_state (
  conv     TEXT PRIMARY KEY,
  last_seq INTEGER NOT NULL,
  max_seq  INTEGER NOT NULL,
  read_seq INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE tombstone (
  conv       TEXT NOT NULL,
  target_seq INTEGER NOT NULL,
  revoke_seq INTEGER NOT NULL,
  PRIMARY KEY (conv, target_seq)
);
CREATE TABLE pending (
  cmid    TEXT PRIMARY KEY,
  conv    TEXT NOT NULL,
  body    BLOB NOT NULL,
  created INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL);  -- schema 版本等
```

- 迁移:`meta.schema_version`,启动时顺序执行(`PRAGMA user_version` 也可);
- 查询接口(v1):按会话分页(seq 游标)、跨会话按时间、按发送者、按 kind、
  子串搜索(`LIKE`,带 `scan_limit` 与可取消,与 `sdk.md` 一致);
- 清理:按会话/时间/all(只删消息,不动 sync 状态)。

**验收**:10 万条写入/查询基准;崩溃与磁盘满演练(写失败不丢游标);Dart 侧
`query` API 跑通。

**工作量**:store 2 天,core StoreCmd 串联 1 天,C ABI/查询协议 1 天,Dart 封装 1 天,
测试 1 天 ≈ 5–6 天。

**落地实现(2026-11-26)**:

- **单文件 SQLite**(不是上面写的 sync.db + messages.db):收到消息要同时写消息
  并推进游标,拆两个文件就得两段提交,崩溃后会留下"消息在、游标没动"或反向的
  裂缝。一个文件、一个事务更简单。WAL + `synchronous=NORMAL`。
- 位置:`sdk/rust/crates/native/src/store.rs`;driver 在 `apply` 里拦截
  `Reply::StoreCmd` 自己落盘(宿主无感),没有配 `store.path` 时保持旧行为转交宿主。
- 查询:`Request 26/27/28` → `Event 21/22/23`;`QueryMessages` 支持
  conv 内分页(before_seq)/跨会话分页(before_ts)/时间窗/sender/kind/子串。
- C ABI:`linkx_client_new_with_config` 的 JSON 增加 `store.path`(目录自动创建);
  `linkx_client_new` 三参数版不落库。
- **未做**:`StoreResult` 回执与 FTS。写库失败当前静默(driver 不阻断交付,
  下次重拉幂等覆盖);全文检索仍是 `CAST(body AS TEXT) LIKE`,与文档既有取舍一致。

### L4 群资料与成员列表(服务端真空缺)

**现状**:`conv` 表只有 `conv_id/state/created_ts`(群主在 `conv_member.role=2`);
`ConvOpCreate` 只有 `conv` 字段;客户端没有任何途径拿到群名和成员。

**设计**:

```sql
-- 直接写进 migrations/0003_conv.sql 的 CREATE TABLE(项目还在开发阶段,
-- 不引入增量 ALTER;e2e 是整库重放 migrations/*.sql,不会漏)。
CREATE TABLE IF NOT EXISTS conv (
    conv_id      text     PRIMARY KEY,
    state        smallint NOT NULL DEFAULT 1,
    owner_uid    bigint   NOT NULL DEFAULT 0,
    created_ts   bigint   NOT NULL,
    name         text NOT NULL DEFAULT '',
    avatar       text NOT NULL DEFAULT '',
    announcement text NOT NULL DEFAULT ''
);
```

- proto `ConvInfo`(新):`conv_id / name / avatar / announcement / owner_uid / member_count / created_ms`;
- `CreateConvRequest` 追加 `name`(向后兼容,老调用方空串);
- 新增 `ConvService.UpdateConvInfo`(群主/管理员可改,记一条 conv_event 便于客户端刷新);
- 新增 `ConvService.ListMembers`(成员:uid/role/state/muted_until/joined_ms);
- gateway 新增客户端命令:
  - `CMD_CONV_MEMBERS = 26` / `CMD_CONV_MEMBERS_RESULT = 27`(读)
  - `CMD_CONV_OP` 的 oneof 追加 `update_info = 5`(写;编号 5–7 早就留着给 mute/set_role/transfer,先占 8)
  - `DialogsResult` 的 `Dialog` 追加 `name/avatar/member_count`(读群列表时一次带回)

**验收**:建群带名字 → 另一个成员 `CMD_DIALOGS` 能看到名字;新人入群后 `CMD_CONV_MEMBERS`
能列出成员;改名后成员端收到事件并刷新。

**工作量**:迁移 + store + service + gateway 命令 + 测试 ≈ 3 天。

### L5 用户资料(显示"人"的前提)

**现状**:linkx 全链路只有 uid,没有昵称/头像。会话列表、群成员、@ 都显示不出名字。

**设计**(只读投影,业务方写入):

```sql
CREATE TABLE user_profile (
    uid        bigint PRIMARY KEY,
    name       text   NOT NULL DEFAULT '',
    avatar     text   NOT NULL DEFAULT '',
    updated_ms bigint NOT NULL
);
```

- 新增 `ProfileService`(gRPC,给可信业务方):
  - `UpsertProfile(uid, name, avatar)` — caller 白名单 `profile:write`
  - `BatchGetProfile(uid[])` — caller 白名单 `profile:read`
- gateway 新增客户端命令 `CMD_PROFILES = 28` / `CMD_PROFILES_RESULT = 29`(批量取);
- 客户端本地缓存资料(宿主库),按 uid 惰性补;
- 为什么不让客户端回查业务方(OA):**第二个业务方接入时就得再拼一套**;投影表一次解决。

**验收**:oax 同步 3 个用户资料 → 客户端 `CMD_PROFILES` 拿到名字/头像 → 会话列表显示人名;
未同步的 uid 显示 `uid:1001` 兜底。

**工作量**:迁移 + store + 服务 + gateway 命令 + 测试 ≈ 2 天(不含 oax 侧同步任务)。

### L6 消息编解码补全(Dart)

**现状**:`sdk/dart/lib/src/control.dart` 的 `LinkxContent` 只有 `text` 的编解码;
图片/文件/卡片/撤回都解不出来。

**设计**:保持手写编解码(现状风格,不引入 protoc 生成依赖),补:

```dart
abstract final class LinkxContent {
  static Uint8List text(String text);
  static Uint8List image({url, thumbUrl, width, height, size});
  static Uint8List file({url, name, size, mime});
  static Uint8List card(LinkxCard card);
  static LinkxContentData decode(List<int> payload);  // 返回 sealed 类型
}
```

`decode` 返回 sealed:`TextContent / ImageContent / FileContent / CardContent / UnknownContent`,
未知类型返回 `UnknownContent`(客户端渲染"当前版本不支持",与协议约定一致)。

**验收**:与 Rust 侧 `proto.rs` 的黄金帧对拍(Dart 编码 == Rust 编码);五种类型 roundtrip。

**工作量**:1.5 天。

### L7 媒体上传客户端封装

**现状**:`cmd/media` 提供 `PUT /media/{kind}` + `GET /media/{key}`(token 认证),
但 Dart SDK 没有任何封装。

**设计**:Dart 包新增 `LinkxMedia`:

```dart
class LinkxMedia {
  Future<UploadResult> upload({required Uint8List bytes, required String kind}); // PUT
  String url(String key);                                                        // 拼下载地址
}
```

- 认证与长连接共用同一个 token(media 服务的 `checkAuth` 走 authclient);
- 上传成功后拿 key,构造 `Content.image/file` 发消息;
- 下载走系统 HTTP(可带 token/签名),不占长连接。

**验收**:上传一张图 → 发 image 消息 → 另一端拉取并显示。

**工作量**:1 天(含 Dart HTTP 层与测试)。

**落地实现(2026-11-26)**:`LinkxMedia` 已进 Dart 包并导出;挂载前缀跟随服务端
`media.prefix`(默认 `/v1/media`,可直接配 `prefix:` 覆盖);上传要求长度已知
(与服务端 `Content-Length` 契约一致),下载有 `maxBytes` 兜底。单测用本地
HttpServer 替身(6 条),真实链路用 `tool/s2_probe.dart` 对 e2e media 服务验证。

### L8 已读回执的客户端消费(小)

服务端已经实现(emit `read.receipt` → pusher),core 只需:
- 在 `CMD_PUSH` 的 kind=`read` 分支解析成 `ReadReceiptEvent` 交给宿主(现在落到 `Unknown`);
- 宿主更新单聊"对方已读"UI。

**工作量**:0.5 天。

**落地实现(2026-11-26)**:不是"落到 Unknown"——回执此前会以 `Deliver` 混进
消息流。现在 `Sync::on_push` 对 `Kind::ReadReceipt` 发独立的
`Effect::ReadReceipt`,由 client 解 `read.v1.ReadReceipt` 产出
`ClientEvent::ReadReceipt`;控制协议复用既有 Event 18(追加 `ts` 字段),
不占 seq、不进本地消息库。契约用例 `read_receipt_no_cursor` 改为断言
`receipts: 1` 且 `deliver: []`。

### L9 @ 强提醒

字段已有(`Text.mention`),服务端目前不校验也不特判。**免打扰是客户端本地概念**,
所以"@ 了要强提醒"可以纯客户端实现(解码 mention 与自己 uid 比对)。
服务端可选:校验 mention 的 uid 是合法用户(防止 @ 不存在的人),优先级低。

**工作量**:客户端 0.5 天,服务端 0(可选)。

**落地实现(2026-11-26)**:Dart 加 `LinkxContentData.mentions(int uid)` 扩展;
服务端仍不校验不特判(显式决策:免打扰是客户端本地概念)。

### L10 离线推送钩子(触达)

**现状**:pusher 对离线用户只计数(`Offline`),没有任何下游。

**设计**:pusher 在"收件人不在线"时,把一条轻量事件发布到 `push` topic
(或 webhook),由**推送网关**负责 APNs/FCM/厂商通道:

```protobuf
message OfflinePushEvent {
  int64  uid      = 1;
  string conv     = 2;
  int64  seq      = 3;
  string kind     = 4;
  string preview  = 5;  // 会话列表摘要,不含正文(隐私)
  int64  count    = 6;  // 合并窗口内累计条数
  int64  ts       = 7;
}
```

- linkx 只负责"发事件",不接入任何厂商 SDK;
- 多端在线判定沿用 presence(任一在线就不推);
- 合并/去重/静默时段由推送网关做。

**验收**:两个客户端,一个离线 → 发消息 → 事件出现在 topic;在线时不发。

**工作量**:1.5 天(linkx 侧)+ 推送网关另立项。

**落地实现(2026-11-26)**:

- `proto/linkx/offline/v1/offline.proto` 定义 `OfflineEvent`,比设计稿多两个
  字段:`mention`(@ 强提醒,推送网关据此绕过免打扰)与 `sender`(供"谁发的");
- 事件走 NATS(subject `linkx.push.offline`,常量 `pusher.OfflineSubject`),
  与已读回执共用一条连接,fire-and-forget;
- 触发条件:收件人不在 routes 里(即 presence 无连接)。部分离线也触发
  (群聊里在线的人不发,离线的人发);
- 只对用户消息(`Kind == ""`)发;conv_event/revoke/read 不产生通知;
- 批内合并:同一批(同会话)只发最新一条用户消息,避免 100 条消息刷 100 个
  事件;跨批/跨会话的合并仍由推送网关按窗口做;
- preview 只给摘要:文本截 40 rune、图片/语音/视频给类型占位、文件带名、
  卡片带标题、未知类型 "[消息]",绝不返回正文全文;
- presence 查询失败时整批算离线(宁可多发一条通知,也不因 Redis 抖动漏掉
  提醒);`pusher_offline_events_total` 指标可观测量。

### L11 冷数据导出(后置)

客户端协议补 `Export` 请求(CMD_HISTORY_EXPORT_*),让"翻到 90 天以前"能下载归档对象。
S2 之后再做。

**落地实现(2026-11-26)**:

- 控制协议:`Export`(建任务,编号 22)此前已有;补 `ExportGet`(轮询/重签,
  编号 29,Rust + Dart),带 `refresh` 标记;
- Dart 高层 `LinkxExport`:建任务 → `waitReady` 轮询(PENDING/RUNNING 间隔
  1 秒,FAILED 抛错) → `download`(GET 下载端点 + gzip 解压 + JSON 行解析);
  `ExportTask` 的 12 个字段全部建模;410(对象过期)给出可识别异常;
- 下载文件格式:`gzip(JSON lines)`,每行 `{seq,ts,sender,kind,body}`,
  body 是 base64 的 `Content` 字节,可直接 `LinkxContent.decode`;
- 与宿主事件泵互斥:导出期间 `LinkxExport` 直接消费 `nextReply()`,
  文档写明(导出是低频操作,建议在"加载更早历史"界面独占);
- 验证:`test/export_test.dart` 10 条(任务解析/轮询/失败/重签/下载解析/410);
  `tool/s4_export_probe.dart` 对真实网关 + 归档器全通(建群 → 建任务 →
  轮询 READY → 冷区空 rows=0 → 错误路径)。

## 3. 分期

| 阶段 | 内容 | 产出 | 预估 |
|---|---|---|---|
| **S1 客户端能直连** | L1 + L2 + **L3** + L4 + L5 + L6 | 历史/已读/建群/群资料/成员/用户资料全部打通,且本地消息库就绪,oax 客户端不需要 BFF 代理 | 14–17 天 |
| **S2 体验完整** | L7 + L8 + L9 | 图片/文件消息、已读回执、@ | 4–5 天 |
| **S3 触达** | L10 ✅ | 离线推送事件(厂商通道另立项;契约见 `docs/offline-push.md`) | 1.5 天 |
| **S4 完整** | L11 ✅ + Web/WASM(P5,📋 评估完成) | 冷数据、浏览器端 | 按需 |

> S1 完成之前,oax 侧**不要**开始做客户端;oax 只做三件不依赖 SDK 的事:
> 图形验证码图片、`authbridge`、通讯录接口与审批通知。这三件与 S1 并行不冲突。

## 4. 协议兼容纪律

- 控制协议是"宿主 ↔ 内核"同版本发布,但仍按**追加**原则扩展:oneof 只加不改,
  字段编号一旦发布不复用;
- C ABI 已有 `LINKX_C_ABI_VERSION`,新增的是 **Request/Reply 字段**而非函数签名,
  不需要升 ABI 版本;如果新增查询类函数(如未来的本地库),再升版本;
- gateway 命令编号:现有最大 29(`CMD_PROFILES_RESULT`),新命令从 30 开始追加
  (26/27 已是 `CMD_CONV_MEMBERS*`);
- `DialogsResult` 的 `Dialog` 加字段是**服务端 → 客户端**的追加,老客户端忽略新字段即可。

## 5. 与 oax 的边界(修订接入方案)

S1 完成后,oax 侧**只剩**这些:

| oax 负责 | 说明 |
|---|---|
| 登录与 token | 现有 identity;补图形验证码图片 |
| `authbridge` | token → uid,给 linkx 网关用 |
| 通讯录 API | 部门树/成员/搜索,V0 设计 §6.4 不变 |
| 消息中心 | 审批/云盘事件 → linkx 卡片/文本(V0 设计 §6.5) |
| 工作台 H5 | V1 |

**不再需要**:客户端用的 IM 代理接口(`/v1/im/history`、`/v1/im/dialogs`、
`/v1/im/convs` 等)、`sys_im_conv` 元信息表 —— 这些随 S1 一起删除。
`sys_im_binding` 保留(uid 分配仍归 oax)。

> 也就是说 `oax/docs/linkx-client-v0-design.md` 的 K1 要反转:客户端直连 linkx,
> oax 不再做 IM BFF。改动清单在该文档的修订说明里。

## 6. 风险

| 风险 | 说明 | 缓解 |
|---|---|---|
| Rust 维护成本 | 本轮改动集中在 core/ffi/dart 三处 | 每项都有契约用例;先做 L2(最小)验证流程 |
| 群资料迁移 | `ALTER TABLE conv` 在生产表上执行 | 字段带默认值,可在线执行;先在生产同构的 e2e 库演练 |
| 用户资料同步 | 业务方要主动推 | oax 侧做一个"用户资料同步"任务(建/改/离职),失败重试 |
| Dart 手写编解码出错 | 与 Rust 对拍 | 黄金帧用例(Dart 编码 == Rust 编码) |
| 客户端库未定 | 消息库落点影响 L3 | S1 先走 B(宿主 drift),不阻塞 |
| 协议冻结 | gateway 命令编号继续追加 | 先冻结编号表,再写实现 |

## 7. 实施顺序(S1 已确认全做)

按依赖与风险排序,每项独立可测:

1. **L2**(0.5–1 天):最小、独立,先解决"全量补拉"硬伤;
2. **L1 的协议与 core**(3–4 天):History/Read/Dialogs/ConvOp 先行;
3. **L4 + L5 服务端**(4–5 天):群资料/成员、用户资料(可与 2 并行);
4. **L3 消息库**(5–6 天):native store + 查询协议,依赖 1、2 的协议形态;
5. **L1 的 C ABI/Dart + L6**(3 天):最后一次打通到 Flutter 可用的 API。

> 2 与 3 可以并行(一个 Rust、一个 Go);4 必须在 1、2 之后;5 收尾。
> 全部完成后,`oax/docs/linkx-client-v0-design.md` 按"直连版"重写定稿。
