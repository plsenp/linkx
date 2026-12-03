---
id: sdk-protocol
title: SDK 控制协议
type: reference
status: active
area: sdk
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: sdk-overview, sdk-local-store, gateway-commands
---

# SDK 控制协议

> TL;DR:宿主与内核之间只有两个字节函数:传 `Request`、收 `Reply`,协议为
> `linkx.sdk.v1`;原生与 wasm 壳只改变"谁执行 I/O",不改变协议。
> 适用:绑定/壳的维护者 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- **唯一的跨 FFI 协议**是 protobuf 信封 `Request` / `Reply`;没有 JSON-RPC,
  也没有每个平台一套业务模型。
- **Request 有 29 个编号,Reply 只有 8 个分支**。业务结果统一走 `Reply.Event`,
  存储动作统一走 `Reply.StoreCmd`。
- **存储是异步通道**:`StoreCmd` 带 `id`,回执按 id 关联、顺序无关。但 native
  壳的 `StoreResult` 回执**尚未实现**,落盘错误当前被忽略。
- **schema 落后于 Rust 实现**:`client.proto` 只回填到 Request 16 / Event 11,
  Rust 已实现的 Request 17–29 / Event 12–23 还没进 proto。生成绑定前必须以
  `control.rs` 为准,不能只靠 schema。
- **没有** `log` / `unsupported` / `fatal` 三种 Reply;不可恢复错误走 `Event.Fatal`,
  日志由宿主自己采集。

## 细节与证据

### Request(宿主 → 内核)

1–16 是 schema 已覆盖的部分;17–29 是 Rust 已支持、schema 待回填的扩展。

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
| 14 | `StoreResult` | StoreCmd 的回执(通道已定义,**回执未实现**) |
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

### Reply(内核 → 宿主)

| 编号 | 名称 | 用途 |
|---|---|---|
| 1 | `Frame` | 要写进连接的完整帧 |
| 2 | `OpenSocket` | 宿主建立连接 |
| 3 | `CloseSocket` | 宿主关闭连接(`reason`) |
| 4 | `ScheduleTimer` | 排定时器(`id/generation/after_ms`) |
| 5 | `CancelTimer` | 取消定时器 |
| 6 | `NeedToken` | 宿主换/续 token 后送 `ProvideToken` |
| 7 | `Event` | 业务事件(Event 1–11 + Rust 已实现 12–23) |
| 8 | `StoreCmd` | 存储指令(见下) |

`Event` 12–23 的已实现扩展:12 `HistoryPage`、13 `ReadAcked`、14
`ReadQueryResult`、15 `DialogsPage`、16 `ConvOpDone`、17 `ExportResult`、
18 `ReadReceipt`、19 `MembersPage`、20 `ProfilesPage`、21 `MessageQueryPage`、
22 `LocalStatsResult`、23 `ClearedResult`。

### StoreCmd 的 8 个分支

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

- native 壳:在存储线程同步执行 SQLite(单文件);`StoreResult` 回执**未实现**,
  driver 对落盘错误直接忽略,也没有 `Event::LocalStoreError`。
- Web 壳:不实现消息库,本地查询规划返回 `Unsupported`(P5 未实施)。
- core 不假设存储同步:每个 `StoreCmd` 带 `id`,回执按 id 关联,顺序无关。

### 绑定形态与线程模型

| 平台 | 绑定 | 状态 |
|---|---|---|
| Android/iOS(未来原生壳) | UniFFI → Kotlin/Swift | 生成物就绪,原生壳未打包 |
| Flutter 桌面/移动 | C ABI(手写 `bindings/c/linkx.h`) | 已实现;`new/post/next_reply/wait_reply/free` + Dart `dart:ffi` 轮询流 |
| Web | wasm-bindgen | **未实施**(P5);规划 `post/poll` + JS adapter |
| 未来 mygo | cgo 调同一 C ABI | 不改 native 库 |

C ABI 的 handle 由 `linkx_client_new*` 创建、`linkx_client_free` 释放一次;
reply 成功时由 SDK 分配 `LinkxBuf`,调用方 `linkx_reply_free`(重复 free 安全);
同一 handle 可并发 `post/next/wait`,free 必须独占。`LINKX_C_ABI_VERSION=1`,
Dart 加载后先校验 `linkx_abi_version()`。

**线程模型(建议用法)**:一个 client 一个 owner 线程执行 `post`/`poll`;所有
`Reply` 在 `poll` 线程产出,平台壳负责派发到 UI 线程。C ABI 因内部队列串行化,
允许同一 handle 并发 `post/next/wait`,但仍建议由 owner 线程调用;`free` 必须独占。

### 认证与网络配置

- 内核不直接访问认证服务:需要 token 时发 `NeedToken`,宿主调认证服务/本地缓存后
  送 `ProvideToken`;内核在过期前提前触发刷新,避免热路径多一次 RTT。
- **没有运行期 `SetNetworkConfig`**:TLS/代理在创建客户端时以 JSON 传入
  (`with_network` / C ABI `linkx_client_new` 配置),改配置需重建客户端。
- TLS 支持内置 webpki roots、`ca_pem`、debug 下的 `insecure_skip_verify`;
  **SPKI 固定与系统根证书桥接未实现**。

## 怎么验证

```sh
cd sdk/rust && cargo test -p linkx-core control   # Request/Reply roundtrip 与精确字节
cd sdk/rust && cargo test -p linkx-ffi            # C ABI 映射/所有权
cd sdk/dart && dart test                          # Dart 控制协议解码
cd sdk/proto && buf lint
```

精确字节回归覆盖 `Reply::Event` 的 payload、`Event::Deliver` 的完整 Record、
`Request::decode` 的 Revoke/TimerFired/SocketData,以及 `CMD_HISTORY` 请求体。

## 相关

- SDK 架构与实现状态:[`overview.md`](overview.md)
- 本地库 schema 与查询边界:[`local-store.md`](local-store.md)
- 网关命令(含 26–31):[`../gateway/commands.md`](../gateway/commands.md)
