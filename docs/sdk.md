# SDK 设计(v2)

> 状态:**设计 v2,取代 v1 的「Go + TS 双实现」方案**。核心已实现(2026-11/12):
> Rust 内核 + native 壳 + C ABI + Dart/Flutter 绑定 + Go 服务端 SDK;
> 分期状态见 §9,落地记录见 §11–§14。未实施的是 P5 Web/WASM 与各节标注的
> 后续项——本文保留设计意图,但「已实现/未实现」以下文的分期表与落地记录为准。
>
> 与 v1 的关系:v1 的 **L3 同步语义**(游标只滞后、缺口不交付、cmid 重发、墓碑持久化、
> 顶号终态)经过评审保留;变的是**实现形态**——客户端内核统一为 Rust 一份,
> 服务端接入用 Go,本地消息库成为 SDK 的一部分(这是对 v1「SDK 不做消息库」的
> 明确反转,见 §10)。

## 0.0 决策变更(2026-11-22):移动端先用 Flutter

移动端(Android/iOS)一期改为 **Flutter 统一实现**,绑定路径随之变化:

| 端 | 绑定 | 状态 |
|---|---|---|
| Android/iOS/桌面 | **Flutter → Dart FFI → C ABI(`linkx-ffi` 的 `extern "C"` 接口)** | 已实现(2026-11-23,见 §14) |
| 未来原生 Android/iOS | UniFFI(Kotlin/Swift) | 生成物已就绪,原生壳立项时再打包 |
| Web | wasm(TS 胶水) | P5 |

理由:移动端只有 Flutter 一个代码库时,Dart FFI 是**一套 C ABI** 而不是
Kotlin+Swift 两套;UniFFI 的类型化优势在"多原生壳"场景才值回成本。
代价:C ABI 需要自己管内存/生命周期(handle + reply 所有权),已在本节之后
的 C ABI 设计中约束。

## 0. 决策摘要

| 项 | 决定 | 理由 |
|---|---|---|
| 客户端内核 | **一份 Rust core(Sans-I/O)** | 4 个客户端目标(Android/iOS/Flutter 桌面/Web)共用同一套 L1–L3,不再有 JS 第二实现 |
| 平台绑定 | UniFFI(Kotlin/Swift)、C ABI(Dart/Flutter 桌面,未来 mygo 用 cgo)、wasm-bindgen(Web) | 三套绑定都只暴露"两个字节函数",不重复定义业务模型 |
| 服务端接入 | **Go Server SDK**(内部服务/OA)+ **Admin 独立包 `sdk/go/adminclient`**(独立端口/令牌) | 后端 Go 栈,与管理权限物理隔离 |
| 跨 FFI 协议 | `linkx.sdk.v1` 的 protobuf `Request` / `Reply` 信封 | 控制面与业务载荷都是字节,四端只需 protobuf 代码生成 |
| 本地存储(native) | **单文件 SQLite**:消息、游标、墓碑、待发送同库(实现已改为单文件,见 §5.1) | 全保留的无界增长不得拖累同步正确性;消息库可清可重建 |
| 本地存储(Web) | 仅 `sessionStorage` 存同步状态;**不建消息库** | Web 不做本地查询(已确认),避免 IndexedDB 与多标签页复杂度 |
| 客户端消息查询 | **native 支持**:分页 / 跨会话 / 发送者 / 类型 / 时间 / 全文(子串);Web 规划返回 `Unsupported` | 能力差异显式化,不假装支持 |
| 全文检索 | 一期 **LIKE 子串扫描**(当前实现对整段 body,只有 limit 1–200;扫描上限/超时/取消尚未实现),二期可换 FTS5 trigram | 「简单实现」优先;LIKE 对中文 2 字词天然可用,代价是扫描成本 |
| 保留策略 | **全保留,不自动淘汰**;清理只能由客户端显式调用 | 已确认;SDK 提供 `LocalStats` + `ClearLocal*` API 与维护任务 |
| 加密 | 一期不做,依赖 OS 沙箱加密;**默认排除系统备份** | 已确认;后续可加 SQLCipher,存储接口预留 |
| 代理 | HTTP CONNECT + Basic + 平台发现;**不支持 PAC/SOCKS/NTLM**;失败不静默直连 | 企业代理必须支持(已确认) |
| 协议兼容 | 服务端支持 N-1/N-2 + capability 协商;移动端不可热更 | 移动内核随 App 发布,兼容期必须显式 |

## 1. 三个接入面

```
                ┌───────────────────────────────┐
   内部服务/OA ─>│ Server SDK(Go)                │──gRPC──> linkx ingress/conv/history/read
                │  caller 身份 + 白名单           │
                └───────────────────────────────┘
                ┌───────────────────────────────┐
   管理后台 BFF ─>│ Admin(Go,internal)            │──gRPC──> AdminService(独立端口)
                └───────────────────────────────┘

   终端(Android / iOS / Flutter 桌面 / Web)
        └─> Rust core(唯一客户端实现)
```

| | Client SDK(Rust) | Server SDK(Go) | Admin(Go, internal) |
|---|---|---|---|
| 使用者 | 终端 App | OA / 业务后端 / bot | 自家 BFF |
| 传输 | 长连接(TCP/TLS/WS/WSS)+ 少量 HTTP | gRPC | gRPC(内网) |
| 身份 | 用户 token | 调用方令牌(`x-linkx-caller`/`x-linkx-token`)+ 方法白名单 | 管理令牌 |
| 能力 | L1–L4 + 本地消息库(native) | `SendAsService`、Conv 管理、History/Read;webhook 验签辅助 | `AdminRevoke`、检索等全量管理能力 |
| 分发 | AAR / XCFramework / dylib / wasm | Go module(私有) | 不进公共分发 |

**边界纪律**:Admin 的 proto 与调用路径**不得进入 Rust 内核**;客户端 proto 子集单独生成
(`msg/gateway/auth/history/read/conv`,不含 `admin`)。

## 2. 架构与模块

```
sdk/
├── spec/                 语言无关:frames.txt(黄金帧)+ conformance/*.json + 回放录制
├── proto/                仅客户端用到的 proto 子集(从 proto/ 裁剪生成)
├── rust/                 cargo workspace
│   ├── core/             Sans-I/O 状态机:codec、auth、心跳、L3、Query/Store 指令编排
│   ├── native/           I/O 壳:tokio + rustls + tungstenite + CONNECT 代理 + SQLite
│   ├── wasm/             导出 core;Web adapter 提供 WS/sessionStorage/timer/visibility
│   ├── bindings/         uniffi(Kotlin/Swift)、C ABI(Dart FFI / mygo)
│   └── conformance/      内存驱动 + JSON runner + native↔wasm parity
└── go/                   Go module:server(含 webhook 验签辅助)/ admin
```

**可移植性守门(CI 强制)**

- `cargo check -p linkx-core --target wasm32-unknown-unknown --no-default-features` 必须绿;
- core 禁止 `std::net` / `std::fs` / `std::thread` / `Instant::now` / `SystemTime::now` / `thread_rng`;
- `cargo-deny` 禁止 core 依赖 `tokio|rustls|rusqlite|sqlx`;
- core 不出现 panic 跨 FFI:所有导出入口 `catch_unwind` 转错误码。

## 3. 控制协议:linkx.sdk.v1

跨 FFI 只有两个方向:宿主把 `Request` 字节交给内核,内核把 `Reply` 字节交回宿主;
native 壳与 wasm 壳只改变"谁执行 I/O",不改变协议。

> **实现注记(2026-12)**:早期设计稿的编号已经演进。**实际编解码以
> `sdk/proto/linkx/sdk/v1/client.proto` 与
> `sdk/rust/crates/core/src/control.rs` 为准**;schema 目前只回填到 Request 16 /
> Event 11,Rust 已实现的 Request 17–29 / Event 12–23 还没进 proto。
> 生成 Kotlin/Swift/prost 绑定时不要用旧编号,也暂时不能只靠 schema。

### 3.1 Request(宿主 → 内核)

1–16 是 schema 已有的部分;17–29 是 Rust 内核已支持、schema 待回填的扩展:

| 编号 | 名称 | 用途 |
|---|---|---|
| 1 | `Connect` | 启动/切换 profile(`device`, `proto_version`) |
| 2 | `ProvideToken` | 回应 `NeedToken`(不是 `set_token`) |
| 3 | `Send` | 发送(`conv`, `cmid`, `content` 字节) |
| 4 | `Revoke` | 撤回(`conv`, `cmid`, `target_seq`) |
| 5 | `Subscribe` | 订阅会话 |
| 6 | `Unsubscribe` | 取消订阅 |
| 7 | `MarkRead` | 本地已读口径(`conv`, `seq`) |
| 8 | `NetworkChanged` | 切网,立即重连 |
| 9 | `Foreground` | 前台 |
| 10 | `Background` | 后台 |
| 11 | `SocketData` | 宿主读到的原始字节 |
| 12 | `SocketClosed` | socket 关闭(`reason`) |
| 13 | `TimerFired` | 定时器到点(`id`, `generation`) |
| 14 | `StoreResult` | StoreCmd 的回执 |
| 15 | `Close` | 关闭 |
| 16 | `Connected` | socket 建立成功 |
| 17 | `History` | 拉远端历史(`conv/dir/seq/limit/req_id`) |
| 18 | `MarkRead`(服务端上报) | 与 7 的本地已读口径区分 |
| 19 | `ReadQuery` | 查已读(`conv/uids`) |
| 20 | `Dialogs` | 会话列表 |
| 21 | `ConvOp` | 群管理(oneof 字节) |
| 22 | `Export` | 冷数据导出任务 |
| 23 | `SyncStateLoaded` | 启动时回灌游标/墓碑/待发送 |
| 24 | `Members` | 群成员列表(`conv/include_left/req_id`) |
| 25 | `Profiles` | 批量用户资料(`uids/req_id`) |
| 26 | `QueryMessages` | 本地消息查询(分页/过滤) |
| 27 | `LocalStats` | 本地库统计 |
| 28 | `ClearLocal` | 清理本地库 |
| 29 | `ExportGet` | 查询/重签导出任务 |

### 3.2 Reply(内核 → 宿主)

实际只有 8 个分支(与 `client.proto` 一致):

| 编号 | 名称 | 用途 |
|---|---|---|
| 1 | `Frame` | 要写进连接的完整帧 |
| 2 | `OpenSocket` | 宿主建立连接 |
| 3 | `CloseSocket` | 宿主关闭连接(`reason`) |
| 4 | `ScheduleTimer` | 排定时器(`id/generation/after_ms`) |
| 5 | `CancelTimer` | 取消定时器 |
| 6 | `NeedToken` | 宿主换/续 token 后送 `ProvideToken` |
| 7 | `Event` | 业务事件;schema 1–11 + Rust 已实现的 12–23(历史页/已读/成员/资料/本地查询等) |
| 8 | `StoreCmd` | 存储指令(见 §3.3) |

**没有** `log` / `unsupported` / `fatal` 这三种 Reply:不可恢复错误走
`Event.Fatal`,日志由宿主自己采。

### 3.3 存储是异步通道(core 仍然没有 I/O)

实际的 `StoreCmd` 有 8 个分支(schema 与 Rust 一致):

```proto
message StoreCmd {
  oneof cmd {
    PersistCursor    persist_cursor    = 1; // 游标
    PersistTombstone persist_tombstone = 2; // 撤回墓碑
    PersistPending   persist_pending   = 3; // 待发送
    RemovePending    remove_pending    = 4;
    UpsertMessages   upsert_messages   = 5; // native 写本地消息库;Web 回 unsupported
    QueryMessages    query_messages    = 6;
    ClearMessages    clear_messages    = 7;
    Stats            stats             = 8;
  }
  uint64 id = 100;
}
```

- native 壳:同步执行 SQLite(单文件,见 §5.1);**`StoreResult` 回执尚未实现**,
  driver 对落盘错误目前直接忽略;也没有 `Event::LocalStoreError`。
- Web 壳:不实现消息库,本地查询返回 Unsupported。
- core 不假设存储是同步的:每个 StoreCmd 带 id,回执按 id 关联,顺序无关。

### 3.4 绑定形态

| 平台 | 绑定 | 状态与导出 |
|---|---|---|
| Android/iOS(未来原生壳) | UniFFI → Kotlin/Swift | 生成物已就绪,原生壳未打包;实际内核构造是 `LinkxClient::new(host, port, device)`,TLS/代理走 `with_network`(不是 `Client(uid, config_bytes)`) |
| Flutter 桌面/移动 | C ABI(手写 `bindings/c/linkx.h`) | 已实现:`linkx_client_new`(创建时 JSON 传 TLS/代理配置)/`post`/`next_reply`/`free`,Dart `dart:ffi` + 轮询流 |
| Web | wasm-bindgen | **未实施**(P5);规划 `post/poll` + JS adapter 实现 WS/sessionStorage/timer/visibility |
| 未来 mygo | cgo 调同一 C ABI | 不改 native 库 |

**线程模型**:一个 client 一个 owner 线程执行 `post`/`poll`;所有 `Reply` 在 `poll` 线程
产出,平台壳负责派发到 UI 线程。禁止从宿主其他线程并发调用 `post`(壳里加锁)。

### 3.5 认证

内核不直接访问认证服务:`AuthResponse` 需要 token 时发 `NeedToken`,
宿主调认证服务(或本地 token 缓存)后送 `Request.provide_token`;内核负责 token 过期前
提前触发刷新(避免热路径上卡一次 RTT)。

## 4. L3 状态模型(沿用 v1)

v1 §3 的两组状态与九条规则继续有效,这里只列出跨语言不变的部分:

| 规则 | 内容 |
|---|---|
| 交付语义 | at-least-once;同一 conv 内 seq **严格递增**交付 |
| 游标 | `LastSeq` 只滞后、不超前;领先的 push 先缓存,不交付 |
| 缺口 | 发现 gap → 发 `History(FORWARD, from=LastSeq)`;补拉空页 → 退避重试;补拉期间新 push 继续缓存 |
| 去重 | `seq <= LastSeq` 丢弃;重复 cmid 命中幂等 |
| 发送 | `Send` 立即返回 cmid;ack 前同 cmid 重发安全;`TIMEOUT`/断线后必须重发 |
| 撤回 | 追加 `kind=revoke` 记录;墓碑持久化;原消息不删不改 |
| 顶号 | 收到 KICK 进终态,不再重连、不再发 AUTH |
| 兼容 | 未知 Cmd 忽略并计数;未知 Content oneof 降级渲染 |
| 订阅 | 未订阅会话只推进 `MaxSeq`/未读,不交付正文;Subscribe 后先补拉再交付 |

v1 的契约用例继续沿用(当前 `sdk/spec/conformance` 15 条),本地查询/存储用例
尚未补齐(§8)。

## 5. 本地消息库(native)

> 这是对 v1「SDK 不做消息库」的反转。触发条件:产品需要**客户端消息查询**
> (分页、跨会话、全文)。代价是 SDK 永久承担 schema 迁移、空间管理与备份策略,
> 这些在 §5.6/§5.7 里写成硬约束。

### 5.1 单文件 SQLite(实现与原设计的差异)

**实际是单文件**,不是设计稿里的 `sync.db` + `messages.db` 两个文件:收到消息 →
写消息 + 推进游标经常要在同一个事务语义里一起完成,拆两个文件会留下
「消息在、游标没动」的崩溃裂缝(见 `sdk/rust/crates/native/src/store.rs` 包注释)。

| 文件 | 内容 | 损坏/写满时 |
|---|---|---|
| 单文件 `<APP 沙箱>/linkx/<uid>/*.db`(路径由 C ABI 的 `store.path` 配置) | 消息、游标、墓碑、待发送、schema 版本 | 本地缓存,可丢弃重建;写失败不应把 SDK 拖死 |

**必须排除系统备份**(iOS `NSURLIsExcludedFromBackupKey`,Android 放
`noBackupFilesDir`):全保留 + 明文(一期不加密)会让备份体积与隐私风险同时失控。
重装、换机不保留本地历史——这是"设备本地缓存"语义,不是账号级同步。

### 5.2 schema(实际 v1)

```sql
CREATE TABLE msg (                -- 已确认记录
  conv    TEXT NOT NULL,
  seq     INTEGER NOT NULL,
  ts      INTEGER NOT NULL,
  sender  INTEGER NOT NULL,
  kind    TEXT NOT NULL DEFAULT '',
  cmid    TEXT NOT NULL DEFAULT '',
  body    BLOB NOT NULL,          -- 原始 Content/ConvEvent/Revoke 字节(透传)
  PRIMARY KEY (conv, seq)
);
CREATE INDEX msg_conv_ts ON msg(conv, ts);
CREATE INDEX msg_ts      ON msg(ts);
CREATE INDEX msg_sender  ON msg(sender, ts);
CREATE INDEX msg_cmid    ON msg(cmid) WHERE cmid <> '';

CREATE TABLE conv_state (
  conv     TEXT PRIMARY KEY,
  last_seq INTEGER NOT NULL,      -- 已连续交付到的位置(只前进)
  max_seq  INTEGER NOT NULL,
  read_seq INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE tombstone (          -- 撤回目标
  conv       TEXT NOT NULL,
  target_seq INTEGER NOT NULL,
  revoke_seq INTEGER NOT NULL,
  PRIMARY KEY (conv, target_seq)
);
CREATE TABLE pending (            -- 未确认发送
  cmid     TEXT PRIMARY KEY,
  conv     TEXT NOT NULL,
  body     BLOB NOT NULL,
  created  INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);
```

schema 版本存在 `PRAGMA user_version`(当前 1);升级只做加法。
**没有** `local_meta` 完整度表,`ListMessages` 也没有 `revoked/pending` 冗余列;
这些是设计稿里的字段,尚未实现。

### 5.3 写入路径

- core 产出 `StoreCmd`(UpsertMessages / PersistCursor / PersistTombstone /
  PersistPending / RemovePending)→ native driver 在存储线程同步调用
  `Store::apply`;落库与状态推进顺序发生。
- `PRAGMA journal_mode=WAL; synchronous=NORMAL`:崩溃最多回滚最后一个事务,
  消息重拉、游标重放,符合 at-least-once。
- **已知缺口**:`StoreResult` 回执与 `Event::LocalStoreError` **尚未实现**,
  driver 对落盘错误目前直接忽略(见 `native/src/driver.rs`)。设计稿里的
  「写失败上报、投递照常」还没有落地。

### 5.4 查询 API(实际实现)

控制协议用 `Request.QueryMessages(26)` / `LocalStats(27)` / `ClearLocal(28)`,
对应 `Event.MessageQueryPage(21)` / `LocalStatsResult(22)` / `ClearedResult(23)`。

`QueryMessages` 请求字段:
`conv / before_seq / before_ts / ts_from / ts_to / sender / kind / query / limit / req_id`。
`conv` 非空时按 `seq` 降序翻页,否则按 `ts` 降序;`limit` 被 clamp 到 1–200。
结果按时间升序返回,带 `has_more` / `next_before_seq` / `next_before_ts`。

`StoredMessage` 字段:`conv / seq / ts / sender / kind / cmid / payload`。
设计稿里的 `revoked/revoked_by_seq/pending`、`oldest_local_seq/newest_local_seq/
contiguous/has_more_local` **都还没有实现**;大白话:当前只能查已落库的记录,
不会合并未发送消息,也不告诉 App 本地缓存是否连续。

**Web**:P5 未实施,没有本地库。设计目标是返回 `Unsupported{feature:"local_store"}`。

### 5.5 全文检索:当前是整段 body 的 LIKE

实际实现(`native/src/store.rs`)是:

```sql
WHERE CAST(body AS TEXT) LIKE '%<query>%'
```

即对整段 protobuf body 字节做子串匹配,不是只索引 `Content.text`;只用
`limit.clamp(1,200)` 控制返回量,**没有** `scan_limit`、查询超时、取消或
`truncated` 标志。`busy_timeout(2s)` 只是 SQLite 忙等超时,不是查询超时。

原设计的边界(只索引文本、20 万行扫描上限、2s 超时、可取消、FTS5 trigram
升级路径)保留为后续目标,不要当成已实现。

### 5.6 全保留的运维边界(必须写进 App 文档)

- **清理只能由客户端显式调用**,默认永不淘汰;`ClearLocal` 只删 `msg` 表,
  游标(`conv_state`)/待发送(`pending`)/墓碑(`tombstone`)不清理。
- 清理后 App 需要重新从远端拉最近几页;当前没有 `local_meta` 完整度表,
  「本地是否连续」需要 App 自己判断。
- 设计中的定期维护(WAL checkpoint、`incremental_vacuum`、FTS 维护)、
  损坏库改名 `.corrupt`、schema 前向迁移、`local_store_unavailable` 事件
  **均未实现**;当前只有 `PRAGMA user_version` 的建表版本号。
- `LocalStats` 给 App 做「存储管理」页:`msg_count / conv_count / pending_count /
  db_bytes`。空间告警由 App 负责,SDK 不做自动删除。

### 5.7 迁移与恢复矩阵

> **当前状态**:v1 只有 `PRAGMA user_version` 建表;下表中的前向迁移、损坏改名、
> 写失败上报、`local_store_unavailable` 事件都还是设计目标,尚未实现。

| 情形 | 行为 |
|---|---|
| schema_version 相同 | 直接打开(当前已实现) |
| 旧版本 | 设计目标:按内置迁移脚本前向迁移;当前 v1 只建表 |
| 版本更高(降级安装) | 设计目标:拒绝并清空本地库(消息可重建) |
| 本地库打不开/损坏 | 设计目标:改名 `.corrupt` 留证,新建空库,发事件提示"本地历史需重建" |
| 本地库写满/写失败 | 设计目标:停止本地写入并上报;当前 driver 忽略错误 |
| 迁移/清库期间的查询 | 设计目标:返回 `local_store_unavailable`,不阻塞收发 |

## 6. 连接、认证、TLS、代理、生命周期

### 6.1 连接与心跳

沿用 v1:心跳 30s、90s 无数据判定死链;指数退避(1s→30s 带抖动);
重连后对所有已订阅会话发 `History(FORWARD, from=LastSeq)` 补拉。
**后台/不可达期间暂停退避计时**,回前台立即重连。

### 6.2 TLS

- rustls;实际 `TlsConfig` 支持内置 `webpki_roots`、`ca_pem`(私有 CA/MDM)与
  `insecure_skip_verify`。**系统根证书平台桥接未做**。
- **SPKI 证书固定(`pinned_spki[]`)未实现**;这是设计目标,不要按已有能力接入。
- `insecure_skip_verify` 仅 debug 构建可用,release 拒绝(用于 e2e 自签网关)。
- 证书错误属于**不可重试**错误,直接上报,不进退避循环。

### 6.3 企业代理(已确认必须支持)

范围:**HTTP CONNECT 隧道 + Basic 认证 + 平台发现**;不做 PAC / SOCKS / NTLM,
也不做 HTTPS(代理本身 TLS)。

流程:`TCP → proxy → CONNECT host:port → 407 处理(Basic)→ 200 → TLS(rustls,目标 host)→ WS 握手`。

- **没有运行期 `SetNetworkConfig` 命令**:代理/TLS 在创建客户端时以 JSON 配置
  传入(`with_network` / C ABI `linkx_client_new` 的配置);改配置需要重建客户端。
- 平台发现由宿主负责,把结果写进创建配置:Android `ProxySelector`/
  `ConnectivityManager`,iOS `CFNetworkCopySystemProxySettings()`,桌面
  `HTTPS_PROXY/HTTP_PROXY/NO_PROXY`;
- 网络切换/回前台时由宿主重新发现并重建/重连(切换网络后旧代理可能不再可用);
- `no_proxy` 匹配到则直连;
- **代理失败绝不静默直连**(否则"公司要求走代理"会变成"看起来走了")。错误分类:
  `ProxyAuthRequired`(不重试,等新凭据)、`ProxyUnreachable/502/504`(退避重试)、
  `ProxyTimeout`(重试)、`TlsError`(不重试;PinMismatch 随 pinning 一起待实现);
- Web 不涉及:浏览器自己处理代理与 PAC。

### 6.4 生命周期钩子

| 钩子 | 内核行为 |
|---|---|
| `on_foreground` | 立即重连(如已断);对已订阅会话补拉;继续心跳/退避计时 |
| `on_background` / `on_visibility_hidden` | 暂停退避计时(避免长时间后台后一次退避过久);心跳可降频;Web 标签页隐藏时同 |
| `on_network_changed` | 立即判定当前 socket 失效(不等 90s 心跳超时),断开重连并按新网络重新发现代理 |
| `on_memory_warning`(可选) | 压缩内存缓存,不丢持久化状态 |

## 7. 版本与兼容

- **客户端内核版本**(semver)独立于服务端;**协议版本**在 `AuthRequest.proto` 携带,
  超出上限回 `UNSUPPORTED_PROTO`;
- 服务端必须支持 **N-1/N-2** 客户端协议;移动端不能热更,兼容期按最慢端设计;
- **capability 协商**:AuthRequest/OK 增加能力位(是否需要?建议随首次协议改动一起加),
  新能力只在双方都声明时启用;
- Web:JS glue 与 wasm **同版本发布**(integrity hash + 版本握手),浏览器缓存旧 wasm
  必须在兼容窗口内可工作,超出则拒绝连接并提示刷新——不允许"半工作";
- proto 演进:oneof 只能追加;未知 Cmd 忽略;未知 Content 降级渲染;
  `linkx.sdk.v1` 是独立包,不随业务 proto 演进频繁变动;
- 绑定 ABI:C ABI 带主版本号(uniffi 自带 checksum 校验);Android/iOS 产物与
  proto 代码生成版本必须来自同一次构建。

## 8. 测试矩阵

| 层 | 内容 | 工具 |
|---|---|---|
| core 单元 | 帧编解码、状态机、游标/缺口/去重/墓碑、发送重试 | `cargo test` + proptest |
| 契约用例 | `sdk/spec/conformance/*.json`:现有 15 条(主要是 L3 同步),本地查询/清理/完整度用例未补齐 | Rust runner(内存驱动) |
| 跨目标 parity | 同一份用例分别在 **native core 与 wasm core** 跑;查询用例标 native-only | **未实施**(wasm 壳未做) |
| wire 对拍 | `sdk/spec/frames.txt` 黄金帧:Go 端(gwx codec)↔ Rust codec 一致 | Go test + cargo test |
| 存储健壮性 | 半写/断电模拟、损坏库、磁盘满、schema 迁移、大库(10 万条)查询延迟 | **未实施**(当前只有常规单测) |
| 真实链路 e2e | Rust CLI(`linkx-sdk-e2e`)跑 8 条:登录/收发/历史/缺口补拉/撤回/已读 | **Rust CLI 未实现**;现有 Dart `real_gateway_probe` 与 C ABI/Android 真机验证 |
| 浏览器 | Playwright:登录、收发、重连补拉、可见性切换 | CI node |
| 故障注入 | 代理 407/502/超时;TLS 错误/Pin 错误;切网 | Rust 集成测试 + 本地 mock 代理 |

**原则**:core 的用例必须能毫秒级跑完(纯内存),真实链路只做少量冒烟;
不要用 e2e 去覆盖语义分支。

## 9. 分期与验收(单人估算 11–14 周,含缓冲)

| 阶段 | 内容 | 验收 |
|---|---|---|
| P0(1.5–2w)✅ | `proto/` 独立 module + `sdk/spec` 黄金帧 + Rust workspace + Go↔Rust wire 对拍 + wasm 体积 spike + SQLite 体积 spike | 字节一致;体积数字出来(wasm/每 ABI)。见 §11 |
| P1(1w,可并行)✅ | Go Server SDK(caller 连接、SendAsService、Conv、History/Read、webhook 验签辅助)+ Admin internal | 内部服务/OA 可联调;SDK 鉴权头被 `internal/caller` 接受(bufconn 测试)。见 §12 |
| P2(3–4w)✅ | `core`:codec、控制协议、认证/心跳状态机、L3、StoreCmd 编排 + 契约用例(内存驱动) | 运行闭环完成,62 项测试全绿;契约完备性两项延后,见 §13.11 |
| P3(3–4w)🟡 | `native` I/O:TCP/TLS/WS、CONNECT 代理、生命周期、SQLite;UniFFI(AAR/XCFramework)+ C ABI;Android/iOS 绑定;Rust e2e CLI | C ABI + Dart/Flutter + Android 真机已通;**iOS/macOS 构建、AAR/XCFramework、WS、Rust e2e CLI 未做**,见 §14 |
| P4(2–3w) | ✅ **已提前实施(2026-11-26)**:本地消息库写入/查询/统计/清理 + 游标/墓碑/待发送落盘 | native 壳 `crates/native/src/store.rs`(单文件 SQLite);查询走控制协议 Request 26/27/28;已用 Dart SDK 对真实网关联调验证。未做:FTS、StoreResult 回执、完整度字段。见 `docs/client-completion.md` L3 |
| P5(2w)⬜ 未实施 | wasm + JS adapter(WS/sessionStorage/timer/visibility)+ parity + 浏览器测试 | Web 收发/补缺口;native↔wasm parity 绿 |
| P6 | 阶段二:OA 卡片动作、离线推送钩子(APNs/FCM 预留) | 随产品阶段 |

**顺序注意**:P3 的绑定流水线是最容易超期的部分(Android NDK/Xcode 交叉编译、
符号化、签名),建议先 Android 后 iOS,Flutter 桌面 C ABI 放最后;P4 与 P3 可部分重叠。

## 10. 风险与未决

| 风险 | 说明/缓解 |
|---|---|
| **LIKE 全表扫** | 全保留 + GB 级库时全局搜索会慢;用 scan_limit/超时/可取消兜底,二期换 FTS5 trigram(API 不变) |
| **无界存储** | 设备空间与备份体积;只能靠 App 的存储管理页 + `LocalStats`;需要产品侧做清理提示 |
| **不加密** | 明文落盘(仅 OS 沙箱);越狱/root/备份泄露是已接受风险;后续 SQLCipher 的迁移成本要预留 |
| **重装丢历史** | 明确定义为设备本地缓存;老消息只能走服务端冷数据导出流程 |
| **Rust 团队与 CI** | 需要 Rust 维护者;CI 增加 mac/Windows runner;crates 需 vendor 进仓库(离线要求) |
| **包体积** | 估算 native 3–6MB/ABI、wasm 300–800KB(raw),P0 出数字后与 App 团队对齐预算 |
| **Web 多标签页** | 无消息库后仅剩 sessionStorage(每 tab 独立);但 **device_id 策略**要定:各 tab 用不同 device 会被服务端视为多端在线,用相同 device 会互相顶号 |
| **大库启动/迁移** | 首屏没准备好时 App 应有占位;迁移失败按 §5.7 清库重同步 |
| **Admin 边界** | 客户端 proto 子集裁剪 + CI 守门;任何 admin RPC 不得进入 Rust 内核 |

### 未决(需要产品/客户端团队后续输入)

1. 客户端消息查询的 UI 排序:全文搜索默认按时间倒序,还是二期加相关性?
2. `max_seq`/未读的展示口径是否由 App 决定(SDK 只提供数值)?
3. Web 一期是否允许"每次打开重新同步"(关闭标签页后状态丢失)?
4. 服务端是否要新增 `ListConvs(uid)`(单聊会话列表在设备无持久化时的恢复能力)?

## 11. P0 落地记录(2026-11-21)

P0 目标:把"打包边界 / 线上字节 / 工具链与体积"从假设变成事实。**已完成**,
唯一未验证项是 Android/iOS 交叉编译(开发机没有 NDK 与完整 Xcode,见下)。

### 11.1 已落地

| 项 | 位置 | 验证 |
|---|---|---|
| `proto/` 独立 Go module | `proto/go.mod`(只依赖 protobuf/grpc) | 根模块 `build/vet` 通过(GOWORK=off 与 workspace 两种模式);`make proto` 幂等 |
| 语言无关黄金帧 | `sdk/spec/frames.txt`(15 条) | Go(gwx codec)生成并校验;Rust core 对同一文件逐字节对拍 |
| wire 基准的生成器 | `e2e/wire_spec_test.go` | `UPDATE_GOLDEN=1 go test ./e2e -run TestWireGoldenGenerate` 可刷新 |
| Rust workspace | `sdk/rust/`(core + conformance 占位) | `cargo test` 12 项全绿(10 单测 + 2 集成) |
| core 分帧实现 | `sdk/rust/crates/core/src/wire.rs` | 与网关逐字节一致;边界/错误语义与 gwx 对齐 |
| 可移植性守门 | `sdk/rust/scripts/portability.sh` | core 可编 `wasm32-unknown-unknown`;依赖/符号扫描通过 |
| 体积 spike | `sdk/rust/spikes/{wasm-size,sqlite-size,baseline-size}` | 数字见 11.2 |

黄金帧覆盖:auth/send/push/ack/error/kick/revoke/read、空 payload、cmd=255、
seq=uint32 max、ext TLV、60KB 大 payload、单字节 payload。

### 11.2 体积与构建代价(本机实测)

| 目标 | 数字 | 说明 |
|---|---|---|
| wasm core + wasm-bindgen 导出 | **50KB raw / 20KB gzip** | 不含 protobuf 生成代码与 JS 胶水;payload 在 P0 是不透明字节。P2/P5 补测 |
| rusqlite(bundled)可执行 | **1.1MB**(基线 279KB,净增 **885KB**) | release、LTO、strip;含 sqlite3.c |
| rusqlite 首次 release 构建 | **7m03s** | 含 crates 下载与 C 编译;缓存后预计 <2min |
| core 单元 + 集成测试 | <0.1s | 纯内存,符合"契约用毫秒级跑"的预期 |

### 11.3 环境与 CI 结论

- Rust 1.97 本机可用;`rustup` 写 `~/.rustup` 在受限环境下不可写,验证时用
  `CARGO_HOME`/`RUSTUP_HOME` 指向可写目录;wasm32 std 通过官方 `rust-std` 包
  手工 sysroot 装到本地(等价于 `rustup target add wasm32-unknown-unknown`)。
- **交叉编译未验证**:本机无 Android NDK、无完整 Xcode(只有 CommandLineTools),
  `aarch64-linux-android` / `aarch64-apple-ios` 无法产出。CI 前置:
  Android NDK + `cargo-ndk`;macOS runner + Xcode;Windows runner(Flutter 桌面)。
- **`cargo vendor` 离线源尚未落地**:当前 `.cargo/config.toml` 用 rsproxy
  镜像,仓库里没有 `vendor/`。设计上的离线分发目标(随仓库/镜像携带 crates)
  仍未完成;workspace 的 `Cargo.lock` 入库,spikes 的 lock 不入库。
- 新增 Makefile 目标:`make sdk-wire`、`make sdk-test`、`make sdk-portability`。

### 11.4 后续待办(P2 前)

1. **未完成**:`cargo vendor` + `.cargo/config.toml` 离线源(P2/P4 已结束但仍未做);
2. **未完成**:Rust 侧 protobuf 代码生成(prost/buf)与 wasm 体积二次实测;
3. Android AAR / iOS XCFramework 的构建链(P3,需要 NDK/Xcode);
4. `sdk/spec/conformance/` 用例与 runner(P2);
5. `sdk/go` Server SDK(P1)。

## 12. P1 落地记录(2026-11-21)

目标:让内部服务 / OA 先能接入(Go),不依赖客户端内核进度。

### 12.1 已落地

| 项 | 位置 | 验证 |
|---|---|---|
| Go Server SDK | `sdk/go`(独立 module `github.com/plsenp/linkx/sdk`) | `GOWORK=off go test ./...` |
| caller 连接与身份 | `sdk/go/server/client.go`(x-linkx-caller/token,default-deny,拨号即等 Ready) | e2e 契约测试:元数据被 `internal/caller` 接受 |
| 业务方法 | `SendAsService`、`Revoke`、`CreateConv/AddMember/RemoveMember/DissolveConv`、`HistoryList`、`MarkRead/GetReads/ListDialogs`;其余走生成的 client | 编译 + 契约测试 |
| 错误分类 | `server.BusinessError`(不重试)vs `server.Retryable`(status codes) | e2e:业务拒绝断言不可重试;Unauthenticated 不可重试 |
| webhook 验签 | `sdk/go/server/webhook`(HMAC-SHA256 + 时间戳 ±5min + constant-time;CardAction 解析) | 8 组反例(篡改/过期/未来/缺头/错密钥/空密钥 fail-closed) |
| Admin 内部客户端 | `sdk/go/adminclient`(独立 `x-admin-token`、fail-closed)。sdk 是独立 module,仓库外的 BFF 可直接 import `github.com/plsenp/linkx/sdk/adminclient` | bufconn 测试:正确令牌通、错误令牌 Unauthenticated、空令牌 Dial 失败 |
| 模块边界 | root `go.mod` 加 `replace .../sdk => ./sdk/go`;sdk 只依赖 proto/grpc | 两种构建模式通过 |

### 12.2 刻意不做

- Server SDK **不把 AdminService 并入 `server`**(它走独立端口/独立令牌,放在 `sdk/go/adminclient`);
- **不提供匿名调用**:Caller 为空时 Dial 直接失败(服务端也是 default-deny);
- **不封装业务权限判定**:群管理/内容类型由服务端按调用方白名单校验,SDK 只搬运。

### 12.3 验收结论

- OA 侧所需的最小闭环已具备:以 bot 身份发消息(`SendAsService`)+ 接收入口
  回调(`webhook.Verify/ParseCardAction`);成员同步所需的 `AddMember/RemoveMember`
  也已封装;
- 管理后台 BFF 可直接用 `sdk/go/adminclient` 访问 AdminService，不经过公共
  `server` 包；sdk 是独立 module，独立仓库的 BFF 也能 import；
- 下一阶段:客户端 Rust core(P2)与 OA 卡片链路(P6)可以并行推进。

## 附录:与 v1 的差异

| 项 | v1 | v2 |
|---|---|---|
| 客户端语言 | Go + TS 双实现 | **Rust 单内核**(native + wasm),无 JS L3 |
| 服务端接入 | v1 未展开 | Go Server SDK + `sdk/go/adminclient`(独立包) |
| 逻辑复用 | 靠 JSON 契约测试对齐两份 L3 | 同一份 L3;契约测试退化为"规格 + parity" |
| 本地消息库 | **明确不做** | native 内置单文件 SQLite,全保留 |
| 全文检索 | 无 | 一期 LIKE 子串,二期 FTS5 trigram |
| 存储安全 | — | OS 沙箱;一期不加密;默认排除备份 |
| 构建 | go build / npm | cargo workspace + Android AAR / XCFramework / dylib / wasm |
| FFI | — | `linkx.sdk.v1` Request/Reply(两个字节函数) |
| 代理 | 未涉及 | HTTP CONNECT + Basic + 平台发现 |
| 契约测试 | 20 条 × Go/TS 两 runner | 15 条 × Rust runner + Go 黄金帧对拍;native/wasm parity 未做 |

## 13. P2 进行中(2026-11-21)

P2 目标:core 从"只有分帧"长成完整的 Sans-I/O 客户端状态机。按里程碑推进。

### 13.1 里程碑 1:L3 同步状态机(已完成)

| 项 | 位置 | 验证 |
|---|---|---|
| 领域类型 | `sdk/rust/crates/core/src/model.rs` | 记录 kind 枚举(消息/会话事件/撤回/card_update/已读/未知);未知类型仍占 seq |
| L3 状态机 | `sdk/rust/crates/core/src/sync.rs` | 13 条单测:顺序交付、重复丢弃、缺口缓存与单次补拉、补拉连续交付、空页 idle、未订阅只记 max_seq、订阅后补拉、已读不占 seq、墓碑、ack/pending、可重试失败保留 pending、reset 保留墓碑/pending、恢复游标后连接 |
| 分层纪律 | core 只吃 `Record`/`Push`(适配层已解 protobuf),不读时钟/不落盘/不联网 | 可移植性守门仍绿;`cargo test` 23 项(10 wire + 13 sync)+ 2 集成 |
| 设计不变量 | 游标只滞后、缺口不交付、重复丢弃;墓碑先于记录交付 | 单测断言 |

### 13.2 里程碑 2:连接会话状态机(已完成)

| 项 | 位置 | 验证 |
|---|---|---|
| 会话状态机 | `sdk/rust/crates/core/src/session.rs` | 15 条单测:start/认证/token、心跳与死链、认证超时、指数退避与重置、KICK/Fatal 终态、前后台暂停恢复、切网立即重连、stale timer 丢弃 |
| 定时器 generation | 每次 Schedule/Cancel 带自增号,到点回传;过期定时器直接丢弃 | 单测断言旧定时器不会断新连接 |
| 设计不变量 | KICK/协议不支持是终态;后台暂停退避计时;切网重置退避并立即重连;认证成功重置退避 | 单测断言 |

`Cmd` 全部是适配层动作(OpenSocket/CloseSocket/Authenticate/SendPing/NeedToken/
ScheduleTimer/CancelTimer/StateChanged),core 仍不读时钟、不建连接。

### 13.4 里程碑 3:契约用例 JSON runner(已完成)

| 项 | 位置 | 验证 |
|---|---|---|
| L3 契约用例 | `sdk/spec/conformance/sync.json`(15 条,语言无关) | runner 全绿 |
| runner | `sdk/rust/crates/conformance`(serde_json 解析,内存驱动 `Sync`) | `cargo test --workspace`:15 条用例 + 38 单测 + 2 集成 |
| 价值 | 同一份用例将用于 native↔wasm parity;换绑定/换语言不用重写"缺口/重连"场景 | — |

落地过程中 JSON 用例抓到一个真实语义 bug:补拉页填上缺口后仍多发了一次
`FetchHistory`(缓存记录尚未交付就判断"还有缺口")。已修:先交付缓存记录,
再决定是否继续补拉——这正是把语义测试与实现解耦的价值。

### 13.5 里程碑 4:protobuf 适配层(已完成)

| 项 | 位置 | 验证 |
|---|---|---|
| 手写 protobuf 编解码 | `sdk/rust/crates/core/src/proto.rs`(Auth/ACK/Send/Error/Kick/Push,含未知字段跳过) | 与 Go 字节逐条对拍 |
| 黄金消息 | `sdk/spec/messages.txt`(由 e2e/proto_spec_test.go 用 Go proto.Marshal 生成) | Go 侧校验 + Rust decode/encode 对拍;8 条消息 + 未知字段前向兼容 |
| 依赖策略 | core 仍不依赖 prost/protoc(离线与交叉编译友好) | portability 通过 |

### 13.6 里程碑 5:Client 门面(Session+Sync+wire+proto 闭环)(已完成)

| 项 | 位置 | 验证 |
|---|---|---|
| Client 门面 | `sdk/rust/crates/core/src/client.rs`:start/connected/token/timer/data/socket_closed/network_changed/background/foreground/subscribe/send;入站帧解码、AUTH/PING/SEND/HISTORY 编码、Push 驱动 L3、缺口自动补拉 | 10 条集成测试 |
| 事件与动作 | `ClientEvent`(StateChanged/NeedToken/Deliver/Cursor/SendAcked/SendFailed/Kicked/Fatal/HistoryRequested)与 `ClientCmd`(Session 动作 + SendFrame) | 多帧合并/半帧缓冲/未知 Cmd 忽略/KICK 终态均有测试 |
| 边界 | 适配层不感知 AUTH/心跳/补拉时机;Revoke 的 target_seq 解码留到里程碑 6 | — |

### 13.7 里程碑 6:历史补拉闭环(已完成)

- `proto::HistoryResult/HistoryMessage` 解码;Client 跟踪在途补拉的连接内 seq→conv,
  收到 `CMD_HISTORY_RESULT` 后喂给 `Sync::on_history_page`;
- 集成测试覆盖完整闭环:push 1 交付 → push 3 触发缺口 → 自动发 HISTORY(锚点=1)
  → 历史页返回 2 → 连续交付 2、3;cargo test --workspace 54 项全绿。

### 13.8 里程碑 7:撤回墓碑解码(已完成)

- `proto::Revoke` 解码(kind=revoke 的 body),Client 在 PUSH 分支解出
  target_seq 交给 Sync 记墓碑;解不出来只少一个墓碑,不影响交付;
- 集成测试:push 1 → push kind=revoke seq2(target=1) → 交付 2 且产生
  `RecordRevoked{target:1,revoke:2}`;cargo test --workspace 55 项全绿。

### 13.9 里程碑 8:HistoryResult 黄金消息对拍(已完成)

- Go 侧生成 `history_result`(ListResponse 两条 Message + has_more)进
  `sdk/spec/messages.txt`;Rust 解码断言字段并 encode 回同一字节;
- cargo test --workspace 55 项全绿;portability 通过。

### 13.10 里程碑 9:控制协议与 FFI 映射(已完成)

| 项 | 位置 | 验证 |
|---|---|---|
| 控制协议 schema | `sdk/proto/linkx/sdk/v1/client.proto` + `buf.yaml` | `buf lint` 通过 |
| 手写 Request/Reply 编解码 | `sdk/rust/crates/core/src/control.rs` | roundtrip 测试;空消息也写 tag+len |
| FFI 映射 | `sdk/rust/crates/core/src/ffi.rs`:`execute(Request)`、`outcome_to_replies`,TimerId/State/CloseReason 与 schema 对齐 | 2 条映射测试 |

### 13.11 里程碑 10:P2 收尾(部分完成)

| 项 | 状态 |
|---|---|
| ClientEvent 全分支映射(Revoid/SendFailed/Error/Fatal/HistoryRequested) | ✅ |
| StoreCmd 编码(PersistCursor/Tombstone/Pending/RemovePending) | ✅ |
| Cursor/RecordRevoked/SendAcked 同时产出持久化指令(事件与存储双通道) | ✅ |
| 控制消息 Go 黄金字节对拍 | ⬜ 延后(需先给 sdk/proto 接 buf 代码生成) |
| session 场景迁入 JSON 契约用例(21+ 条) | ⬜ 延后(现有 15 条 L3 契约) |

验收口径:P2 的**运行闭环**已具备(连接/认证/心跳/发送/接收/L3 交付/缺口补拉/
撤回墓碑/历史页/FFI 字节协议),测试 62 项全绿;剩余两项是"契约完备性"工作,
不影响 P3 绑定开工。
- 控制协议:`linkx.sdk.v1` Request/Reply 的 Rust 类型(手写 prost derive 或 build 期生成),先接 `Send`/`History`/`Subscribe` 的最小闭环;
- 契约用例 JSON runner:`sdk/spec/conformance/*.json` 在内存驱动上跑,作为 native↔wasm parity 的共同执行器;
- protobuf 适配层:gateway/msg/history 的 Rust 解码(放适配 crate,core 不引入 prost)。

### 13.3 当前边界

- L3 不负责"要不要交付给 UI 线程/落盘/broadcast":这些是 `Effect`,由 native/wasm 壳执行;
- 已读回执仍走 `Effect::Deliver`,但业务层应按 kind 忽略正文(回执不占 seq);
- 撤回的 target_seq 由适配层从 `msgv1.Revoke` 解出后放入 `Push.revoke_target`。


## 14. P3 进行中:C ABI + Dart/Flutter 绑定(2026-11-23)

目标:让 Flutter 桌面/移动**不经过 Kotlin/Swift 原生壳**直接使用 Rust 内核。
C ABI 是这一期的正式绑定,Dart 包是第一个消费者;UniFFI 生成物保留给未来原生壳。

### 14.1 C ABI 契约

| 项 | 决定 |
|---|---|
| 头文件 | 手写 `sdk/rust/bindings/c/linkx.h`(不是 cbindgen 生成) |
| 导出 | `linkx_client_new` / `linkx_client_new_with_config` / `linkx_client_post` / `linkx_client_next_reply` / `linkx_client_wait_reply` / `linkx_reply_free` / `linkx_client_free` / `linkx_last_error` / `linkx_version` / `linkx_abi_version` |
| handle 所有权 | `*_new*` 创建,`linkx_client_free` 释放一次;free 必须是最后一个调用 |
| reply 所有权 | 成功时 SDK 分配 `LinkxBuf`,调用方 `linkx_reply_free`;free 清零,重复 free 安全 |
| 线程安全 | 同一 handle 可并发 post/next/wait;reply 队列内部串行化,post 无锁;free 必须独占 |
| 错误 | 负错误码 + thread-local `linkx_last_error`;所有入口 `catch_unwind`,release 保留 `panic = "unwind"` |
| 配置 | 明文用三参数构造函数;TLS/代理用 JSON(`tls.ca_pem`、`tls.insecure_skip_verify`(仅 debug)、`proxy.*`) |
| 版本 | `LINKX_C_ABI_VERSION=1`;Dart 加载后先校验 `linkx_abi_version()` |

实现要点:

- `LinkxClient` 内的 `Driver` 已改成可跨线程:reply receiver 加 `Mutex`,
  `post` 走无锁 channel;`Driver::drop` 发 `Request::Close` 并 join,避免
  每 free 一个 handle 泄漏一个 runtime 线程。
- `poll_timeout` 会一次取完 channel 里所有 reply;C ABI 用 `VecDeque` 保留
  第一条之外的 reply,否则同一次回调里的 StateChanged/Deliver 会丢。
- release profile 的 `panic` 从 `abort` 改为 `unwind`,否则 `catch_unwind` 失效。

### 14.2 落地与验证

| 项 | 位置 | 验证 |
|---|---|---|
| C ABI | `sdk/rust/crates/ffi/src/c_abi.rs` | `cargo test -p linkx-ffi`:3 条集成测试 |
| 头文件 | `sdk/rust/bindings/c/linkx.h` + `compile_check.c` | `make sdk-c-header`(C11 `-Wall -Wextra -Werror`) |
| C ABI 冒烟 | `sdk/rust/crates/ffi/tests/c_abi.rs` | 测试不 import Rust 类型,直接声明 `extern "C"`;覆盖 handle/reply/错误码/并发:NeedToken→Ready→Subscribe→Send→ACK+Push→Deliver/Cursor |
| Dart 包 | `sdk/dart` | `dart test`:52 条(content/export/media/conv_op/客户端/卡片/事件等) |
| 假网关 | `sdk/dart/test/fake_gateway.dart` | 独立实现 LengthField v2 + gateway protobuf,不与 Rust 共用代码 |
| Flutter 示例 | `sdk/flutter/linkx_demo` | `flutter test`(widget);真实 UI 运行需 Xcode/Android SDK |
| 真实网关 | `sdk/dart/tool/real_gateway_probe.dart` | e2e 形态 A(authmock+core+gateway):`--insecure` 与「私有 CA + leaf 证书」两条路径都跑到 `OK` |
| Android 真机 | `sdk/flutter/linkx_demo/integration_test/` | USB 手机(Android 17/arm64)上三条:SDK 级 `NeedToken→Ready→Send→Ack→Push`;调试 UI 级填表/点连接/点发送后 `Delivered`;IM demo 级 Alice/Bob 双客户端互发并互相收到 |
| IM demo | `sdk/flutter/linkx_demo/lib/im_demo.dart` | 同机双账号(Alice 1001 / Bob 1002)各自一个 `LinkxClient`;双 Tab 消息气泡、Ready 状态、发送框;真机 `android_im_demo_test.dart` 已跑通 |
| Android APK | `sdk/flutter/linkx_demo/tool/build_android_native.sh` | NDK 28.2 交叉编译 arm64 `.so`(release 3.4MB);`flutter build apk --release` 通过(50.6MB,含 debug 门禁关闭后的 release 库) |

`insecure_skip_verify` 只用于 e2e 自签网关(现有 e2e 证书是 CA-as-end-entity,
rustls 严格拒绝);release 构建会拒绝该配置。正常的私有 CA 路径已用临时
CA+leaf 证书验证。

### 14.3 过程中修掉的内核 bug

这些问题在 C ABI/Dart 联调前没有被单元测试发现,因为旧测试只断言
`reply.encode()` 非空:

1. `Reply::Event` 的 payload 被写进局部变量后丢失,所有业务事件在线上都是
   `[0x3a,0x00]`(0 长度 event)。修在 `crates/core/src/control.rs`,并加
   精确字节回归测试;
2. `Event::Deliver` 把 Record 又包了一层 `field=3`,宿主解出的 `conv` 为空。
   修在 `control.rs`,加 Deliver 精确字节测试;
3. `Request::decode` 的 Revoke/TimerFired/SocketData 没有读字段(返回全零),
   握手/定时器/宿主回灌字节会被静默改写。已修并补 roundtrip 测试;
4. native driver 的 `poll()` 一次取完所有 reply,而 UniFFI/C ABI 只返回第一条,
   导致事件丢失。C ABI 用 pending 队列修复;UniFFI 仍按旧方式返回 `Vec`,不受影响;
5. `Event::Deliver` 只带 conv/seq,宿主拿不到消息正文,无法做 IM。控制协议 schema
   里 `Event.delivered` 本来就是完整 `Record`;现已把 ts/sender/kind/cmid/payload
   全量透传,并补 Rust/Dart/C ABI 测试;
6. `CMD_HISTORY` 的请求体按 gRPC `history.v1.ListRequest` 编码(uid=1/conv=2...),
   而网关要的是 `gateway.HistoryRequest`(conv=1/direction=2/seq=3/limit=4),
   线上表现为网关回 `conv is required`。已修 `proto::HistoryRequest` 字段号,
   并在 `client_flow` 加了 CMD_HISTORY 黄金字节回归。这个 bug 是 IM demo
   真机手动试用时暴露的:出现 seq gap 触发补拉后 Bob 页显示服务端错误。

### 14.4 环境限制

- Android 侧已具备并验证:SDK 在 `/opt/homebrew/share/android-commandlinetools`
  (build-tools 36.0.0 / NDK 28.2),Rust `aarch64-linux-android` 已装,USB 手机
  `24129PN74C`(Android 17/arm64)上 `flutter test integration_test` 两条全绿;
  `macos/`、`android/`、`ios/` runner 已生成并入库;没有本地模拟器,调试走 USB。
  Android release APK 也已成功构建(50.6MB)。
- 本机只有 CommandLineTools,没有完整 Xcode;macOS/iOS 构建仍未执行。
- Android AAR / iOS XCFramework 仍需 CI(带 Xcode)产出;这与 §11.3 的结论一致。
- 真机 integration test 依赖本机 e2e 网关 + `adb reverse tcp:8080 tcp:8080`;
  IM demo 同机双账号就是在这条链路上验证的;
  `insecure_skip_verify` 需要 debug 版 `.so`(`debug_assertions` 开启),
  生产 release 必须用正常 CA 证书。
- 当前工作区 `jniLibs` 里放的是 debug `.so`(便于直接 `flutter run` 连 e2e);
  打 release APK 前执行 `./tool/build_android_native.sh`(不带 `--debug`)覆盖。
- `dart` 在本机是 Flutter 自带的 SDK,直接调用 `dart` 会因 Homebrew SDK
  缓存只读而失败;用 `sdk/flutter/bin/cache/dart-sdk/bin/dart` 或给
  `flutter test` 足够权限即可。CI 不受影响。

### 14.5 下一步

1. iOS/macOS 真机与 release 打包(需要完整 Xcode);Android APK 签名/上架;
2. Dart isolate pump:把 `LinkxClient` 移出 UI isolate(当前 `replies()` 是非阻塞
   轮询,已够用但会占 UI 定时器);
3. Flutter 侧 TLS 系统根证书桥接(当前桌面/Android 用 Mozilla roots + 手工 CA;
   系统根需要平台通道);
4. AAR/XCFramework 打包与 CI 交叉编译。
