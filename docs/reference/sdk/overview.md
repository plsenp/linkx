---
id: sdk-overview
title: SDK 总览
type: reference
status: active
area: sdk
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: sdk-protocol, sdk-local-store, gateway-protocol
---

# SDK 总览

> TL;DR:客户端只有一份 Rust 内核(Sans-I/O),native 壳负责 I/O 与 SQLite,
> wasm 壳 + JS 胶水留给 P5(未实施);服务端接入用 Go Server SDK,Admin 独立包。
> 适用:客户端/服务端接入方 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- **客户端内核统一为 Rust 一份**:L1–L4 状态机全部在 `linkx-core`,不存在 JS 第二实现。
  平台差异只体现在 I/O 壳与绑定(native: tokio/rustls/WS/代理/SQLite;Web: 浏览器 API)。
- **三个接入面**:Client SDK(Rust,终端)、Server SDK(Go,OA/业务/bot)、
  Admin(Go,internal,独立端口/令牌)。Admin proto 与调用路径不得进入 Rust 内核。
- **当前状态**:P0、P1、P2、P4 已完成;P3 的 C ABI + Dart/Flutter + Android 真机已通,
  iOS/macOS 构建、AAR/XCFramework、native WS、Rust e2e CLI 未做;P5 Web/WASM 未实施。
- **本地消息库是对 v1「SDK 不做消息库」的反转**:native 内置单文件 SQLite,全保留、
  默认不淘汰、一期不加密;Web 明确不建消息库。细节见
  [`local-store.md`](local-store.md)。
- **未实现的能力必须显式标注**:`StoreResult` 回执、FTS、SPKI 固定、系统根证书桥接、
  native↔wasm parity 等都不能按已有能力对外承诺。

## 细节与证据

### 三个接入面

| | Client SDK(Rust) | Server SDK(Go) | Admin(Go, internal) |
|---|---|---|---|
| 使用者 | 终端 App | OA / 业务后端 / bot | 自家 BFF |
| 传输 | 长连接(TCP/TLS;WS 规划未实现)+ 少量 HTTP | gRPC | gRPC(内网) |
| 身份 | 用户 token | `x-linkx-caller` / `x-linkx-token` + 方法白名单 | 管理令牌 |
| 能力 | L1–L4 + 本地消息库(native) | `SendAsService`、Conv 管理、History/Read、webhook 验签辅助 | `AdminRevoke`、检索等全量管理 |
| 分发 | AAR / XCFramework / dylib / wasm | Go module(私有) | 不进公共分发 |

**边界纪律**:客户端 proto 只生成 `msg/gateway/auth/history/read/conv` 子集,不含 `admin`;
Admin 的 proto 与调用路径不得进入 Rust 内核。

### 代码结构

```
sdk/
├── spec/                 语言无关:frames.txt(黄金帧)+ conformance/*.json + 消息对拍
├── proto/                linkx.sdk.v1 控制协议(独立 module)
├── rust/                 cargo workspace
│   ├── core/             Sans-I/O:codec、auth、心跳、L3、Query/Store 编排
│   ├── native/           I/O 壳:tokio + rustls + tungstenite + CONNECT 代理 + SQLite
│   ├── wasm/             规划中的 wasm 壳(P5,未实施)
│   ├── bindings/         UniFFI(Kotlin/Swift)、C ABI(Dart FFI / mygo)
│   └── conformance/      内存驱动 + JSON runner
├── go/                   Go module:server(含 webhook 验签辅助)/ adminclient
├── dart/                 Dart FFI 包(第一个 C ABI 消费者)
└── flutter/linkx_demo    Flutter 示例与真机集成测试
```

**可移植性守门(CI 强制)**:`cargo check -p linkx-core --target wasm32-unknown-unknown
--no-default-features` 必须绿;core 禁止 `std::net` / `std::fs` / `std::thread` /
`Instant::now` / `SystemTime::now` / `thread_rng`;`cargo-deny` 禁止 core 依赖
`tokio|rustls|rusqlite|sqlx`;所有导出入口 `catch_unwind` 转错误码。

### 关键设计决定

| 项 | 决定 | 理由 |
|---|---|---|
| 客户端内核 | 一份 Rust core(Sans-I/O) | 移动/桌面/Web 共用同一套 L1–L3 |
| 平台绑定 | UniFFI、C ABI、wasm-bindgen | 三套都只暴露"两个字节函数",不重复业务模型 |
| 跨 FFI 协议 | `linkx.sdk.v1` 的 protobuf `Request`/`Reply` | 控制面与载荷都是字节 |
| 本地存储(native) | 单文件 SQLite | 消息与游标同事务,避免"消息在、游标没动"的裂缝 |
| 本地存储(Web) | 仅 `sessionStorage` 存同步状态,不建消息库 | 避免 IndexedDB 与多标签页复杂度 |
| 消息查询 | native 支持分页/跨会话/发送者/类型/时间/子串;Web 规划 `Unsupported` | 能力差异显式化 |
| 全文检索 | 一期整段 body 的 `LIKE`,二期可换 FTS5 trigram | 简单优先;中文 2 字词可用 |
| 保留策略 | 全保留,仅客户端显式清理 | 产品已确认 |
| 加密 | 一期不做,依赖 OS 沙箱;默认排除系统备份 | 后续可加 SQLCipher |
| 代理 | HTTP CONNECT + Basic + 平台发现;失败不静默直连 | 企业代理必须支持 |

### L3 同步语义(跨端不变)

| 规则 | 内容 |
|---|---|
| 交付语义 | at-least-once;同一 conv 内 seq 严格递增交付 |
| 游标 | `LastSeq` 只滞后、不超前;领先的 push 先缓存,不交付 |
| 缺口 | 发现 gap → 发 `History(FORWARD, from=LastSeq)`;补拉空页退避重试,期间新 push 继续缓存 |
| 去重 | `seq <= LastSeq` 丢弃;重复 cmid 命中幂等 |
| 发送 | `Send` 立即返回 cmid;ack 前同 cmid 重发安全;`TIMEOUT`/断线后必须重发 |
| 撤回 | 追加 `kind=revoke` 记录;墓碑持久化;原消息不删不改 |
| 顶号 | 收到 KICK 进终态,不再重连、不再发 AUTH |
| 兼容 | 未知 Cmd 忽略并计数;未知 Content oneof 降级渲染 |
| 订阅 | 未订阅会话只推进 `MaxSeq`/未读,不交付正文;Subscribe 后先补拉再交付 |

### 分期与实现状态

| 阶段 | 内容 | 状态与边界 |
|---|---|---|
| P0 | proto 独立 module、黄金帧、Rust workspace、体积 spike | ✅ 2026-11-21;交叉编译未验证 |
| P1 | Go Server SDK + Admin internal | ✅ 2026-11-21;caller/webhook/adminclient 可用 |
| P2 | core:codec、控制协议、认证/心跳、L3、StoreCmd 编排 | ✅ 运行闭环,62 项测试全绿;契约完备性两项延后 |
| P3 | native I/O、SQLite、C ABI、Dart/Flutter | 🟡 C ABI/Dart/Android 已通;iOS/macOS、AAR/XCFramework、WS、e2e CLI 未做 |
| P4 | 本地消息库写入/查询/统计/清理 | ✅ 2026-11-26;`StoreResult`、FTS、完整度字段未做 |
| P5 | wasm + JS adapter + parity + 浏览器测试 | ⬜ 未实施,见 [`2026-12-web-wasm.md`](../../plans/2026-12-web-wasm.md) |
| P6 | OA 卡片动作、离线推送钩子 | 卡片 2a 已实现,2b/2c 待实施;推送事件已落地,厂商通道另立项 |

### 已实现范围(L1–L11 实施记录)

| 项 | 结果 |
|---|---|
| L1 控制协议 | Request 17–25 / Event 12–20 打通,含历史、已读、会话列表、群管理、导出 |
| L2 sync 回灌 | `SyncStateLoaded` → 恢复游标/墓碑/待发送;回灌后只补增量 |
| L3 消息库 | native 单文件 SQLite;查询/统计/清理走 Request 26/27/28 → Event 21/22/23 |
| L4 群资料/成员 | `conv` 加 name/avatar/announcement;`CMD_CONV_MEMBERS` 26/27;Dialogs 带群资料 |
| L5 用户资料 | `user_profile` 投影 + `ProfileService` + `CMD_PROFILES` 28/29 |
| L6 Dart 编解码 | image/file/card + `decode()`,未知类型返回 `UnknownContent` |
| L7 媒体封装 | `LinkxMedia` 上传/下载/URL 解析,prefix 默认 `/v1/media` |
| L8 已读回执 | 独立 `ReadReceipt`,不占 seq、不进本地库;Event 18 |
| L9 @ 提醒 | Dart `mentions(uid)` 纯客户端判定,服务端不特判 |
| L10 离线触达 | `OfflineEvent` 发布到 NATS `linkx.push.offline`,不含正文 |
| L11 冷数据导出 | Request 29 `ExportGet` + Dart `LinkxExport`(轮询/重签/410) |

### 明确未实现

- **Web/WASM(P5)**:wasm 壳、JS 胶水、浏览器测试、native↔wasm parity 全未做。
- **iOS/macOS 构建、AAR/XCFramework 打包**:需要完整 Xcode 与 CI。
- **native WS 传输、Rust e2e CLI**:当前真实链路验证靠 Dart `real_gateway_probe` 与
  Android 真机,不是 Rust CLI 的 8 条 e2e。
- **`StoreResult` 回执与 `Event::LocalStoreError`**:落盘错误当前被 driver 忽略。
- **FTS5、扫描上限/超时/取消、完整度字段**:查询仍是整段 body 的 `LIKE`。
- **SPKI 证书固定、系统根证书平台桥接**:TLS 只支持内置 webpki roots、`ca_pem`、
  debug 下的 `insecure_skip_verify`。
- **cargo vendor 离线源、存储健壮性演练、control proto 全量回填**。
- **OA 阶段二 2b/2c**:卡片动作命令 30/31 与 `SyncConvMembers` 尚未实现。

## 怎么验证

```sh
cd sdk/rust && cargo test --workspace      # core/conformance/FFI
cd sdk/dart && dart test                   # Dart 编解码与客户端
cd sdk/go && GOWORK=off go test ./...      # Server SDK / adminclient
cd sdk/rust && ./scripts/portability.sh    # wasm32 与依赖守门
```

真实链路:Dart `tool/real_gateway_probe.dart --store ...` 覆盖 AUTH → Send →
Delivered → SQLite 落盘 → QueryMessages → LocalStats → ClearLocal;
Android 真机用 `flutter test integration_test`。

## 相关

- 控制协议编号与 StoreCmd 分支:[`protocol.md`](protocol.md)
- 单文件 SQLite、schema 与查询边界:[`local-store.md`](local-store.md)
- 网关线上协议:[`../gateway/protocol.md`](../gateway/protocol.md)
- Web/WASM 计划:[`../../plans/2026-12-web-wasm.md`](../../plans/2026-12-web-wasm.md)
