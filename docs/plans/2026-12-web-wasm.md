---
id: plan-web-wasm
title: 计划: Web/WASM (P5)
type: plan
status: draft
area: sdk, web
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: sdk-overview
---

# 计划: Web/WASM (P5)

> TL;DR:前置已就绪——`linkx-core` 可编译 `wasm32-unknown-unknown`,网关已支持
> `wss`;剩余是 wasm 壳 + JS 胶水 + 浏览器测试,约 2 周。**当前未实施**。
> 适用:Web 客户端/SDK ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 目标

1. 在浏览器里跑同一份 Rust `linkx-core`:wasm-bindgen 导出 `start/post/on_data/
   next_reply` 等字节接口,与 native 壳同构。
2. JS/TS 胶水负责浏览器 I/O:WebSocket 字节流拼接、定时器、可见性、重连。
3. 同步状态只放 `sessionStorage`;**不建本地消息库**。历史走远端 `History` 或冷导出。
4. 用 Playwright 在真实浏览器里连 e2e 网关,覆盖登录、收发、断线重连、可见性切换。
5. 提供 native ↔ wasm 的契约帧 parity(同一组 Request/Reply 字节)。

## 非目标

- **不做 IndexedDB,不做本地消息库**:Web 不承担本地查询;消息类 `StoreCmd` /
  `QueryMessages` 返回 `Unsupported`,不要再按 IndexedDB 方案实现。
- 不改网关协议:WS 与裸 TCP 共用同一端口、同一 LengthField 帧语义。
- 不做 Web 端离线推送/后台保活;移动浏览器后台被挂起时靠重连 + 重放。
- 不在本期做体积深度优化;先保证功能闭环。

## 当前状态

**未实施(2026-11-26 评估完成)**。已验证的前置事实:

| 验证 | 结果 |
|---|---|
| `cargo build -p linkx-core --target wasm32-unknown-unknown --release` | ✅ 通过(无平台依赖,约 1.5s) |
| 网关门 WebSocket Upgrade(TLS) | ✅ `HTTP/1.1 101 Switching Protocols` |
| 协议栈复用 | ✅ WS 与裸 TCP 共用同一端口、同一 LengthField 帧语义 |

网关链路(`internal/gateway/server.go`):

```
std(单端口监听) → mux(首字节嗅探) → wsstream(WS 握手) → LengthField 分帧
```

`wsstream` 把 WS 会话降级成字节流 `net.Conn`:读跨 message 边界连续返回字节,
写一次调用 = 一条 binary message,文本 message 视为协议错误。JS 侧把收到的每条
message 顺序追加进缓冲区交给 `on_data` 即可;core 的 `inbuf` 已处理半帧/粘帧。

## 细节与证据

### 架构

```
浏览器
  JS 胶水(TS)
    ├─ WebSocket(wss)→ 网关 mux → wsstream → 同一份 Frame
    ├─ 定时器:core ScheduleTimer → setTimeout → TimerFired
    ├─ 可见性:visibilitychange → Background/Foreground
    └─ 存储:仅 sessionStorage 保存同步状态;不建本地消息库
  wasm 壳(linkx-core 的 wasm-bindgen 导出)
    ├─ start() / post(Request 字节)
    ├─ on_data(SocketData) / on_connected / on_closed
    └─ next_reply() → Reply 字节
```

wasm 壳只做"状态机 + 编解码",I/O 全在 JS;这与 native 壳的分工一致
(native 用 tokio 做 I/O,wasm 用浏览器 API)。

### 与 native 壳的差异

1. **传输**:WS message 边界 ≠ 业务帧边界。JS 按收到的 message 顺序拼接后交给
   `on_data`;core 自行处理半帧/粘帧。
2. **本地消息库:不做**。浏览器没有 SQLite;同步状态放 `sessionStorage`,
   消息类存储指令返回 `Unsupported`。
3. **定时器**:core 输出 `ScheduleTimer{id,generation,after_ms}`,JS 用 `setTimeout`
   转发,到点回灌 `TimerFired{id,generation}`;过期 generation 由 core 丢弃。
4. **可见性**:`document.visibilitychange` → `Background`/`Foreground`
   (暂停心跳/死链计时,回前台立即重连)。
5. **随机数/cmid**:cmid 由宿主(业务层)生成,core 不需要随机数源。
6. **代理/TLS**:浏览器自己处理代理与 PAC;`wss` 由浏览器校验证书,不做 SPKI 固定。

### 工作量拆分(≈2 周)

| 项 | 内容 | 估时 |
|---|---|---|
| P5a wasm 壳 | `crates/wasm` + wasm-bindgen 导出(post/on_data/next_reply/start),与 C ABI 同构;`crate-type=["cdylib"]` | 2–3 天 |
| P5b TS 胶水 | WS 字节流拼接、定时器、可见性、sessionStorage 同步状态、重连 | 3–4 天 |
| P5c 浏览器验证 | Playwright 起页面连 e2e 网关:登录/收消息/发消息/断线重连;TLS 自签处理 | 2–3 天 |
| P5d parity | native ↔ wasm 的契约帧对拍(同一组 Request/Reply 字节),复用 `sdk/spec` | 2 天 |
| P5e 体积与文档 | wasm 体积预算(历史测量:core 50KB raw / 20KB gzip)、使用文档 | 1–2 天 |

### 决策

- **sessionStorage 而非 IndexedDB**:Web 不做本地查询已确认;sessionStorage 随
  标签页关闭丢失,Web 不承担本地历史。同步状态同样是明文,边界与 native 的
  "设备本地缓存"一致。
- **先做 P5a+P5b+P5c(能收发即可)**,P5d parity 与 P5e 体积优化随后。
- **不阻塞 OA 接入**:建议 oax 落地后再排期。

### 风险与待确认

- **WS 帧 vs LengthField 的客户端侧对称**:服务端 `wsstream` 已有 Go 实现;JS 按
  "读拼字节流、写一条 message 一次"对齐,需要一份 JS ↔ Go 对称性测试(复用 e2e)。
- **Origin/CORS 校验**:浏览器 WS 握手带 `Origin`,网关当前不校验(移动端不发送)。
  上 Web 前建议在 wsstream 增加可选 Origin 白名单(部署配置);仍需 token 才能 AUTH,
  风险有限但应显式。
- **移动浏览器后台**:WS 会被系统挂起;依赖重连 + 重放,与移动端一致,不需要新机制。
- **多标签页 device_id**:各 tab 用不同 device 会被服务端视为多端在线,用相同 device
  会互相顶号。策略需产品/客户端团队定;本期至少写进接入文档。
- **TLS 自签**:Playwright 测试需处理自签证书;浏览器对 `wss` 的证书校验不能像
  native 那样 `insecure_skip_verify`。

## 验收标准

1. Chromium 打开测试页,能完成 AUTH → Ready → 订阅 → 发送 → 接收 → ack。
2. 断网/关标签页重开:能从 `sessionStorage` 回灌游标,不回到 seq 0 全量补拉。
3. 制造 seq gap:core 发 `History` 补拉,页面连续显示消息。
4. `visibilitychange` 隐藏/恢复:后台暂停计时,回前台立即重连并补拉。
5. `QueryMessages` 在 Web 返回 `Unsupported`,不崩溃、不假装有本地库。
6. 同一组契约用例在 native core 与 wasm core 上结果一致(P5d parity)。
7. wasm 体积有数字并记录(raw/gzip,含/不含 protobuf 与胶水)。
8. Playwright 用例进 CI,能连 e2e 网关稳定跑通。

## 关闭条件

- P5a–P5c 全部落地,验收 1–5 有自动化用例;
- P5d parity 绿(若暂缓,必须在文档明确写"未做",不能默认宣称);
- wasm 体积数字与使用文档更新到 SDK 总览;
- 本计划改 `status: active` 并归档为实施记录,或在决定不做时改为 `deprecated`
  并说明替代方案。

## 怎么验证

```sh
cd sdk/rust
cargo build -p linkx-core --target wasm32-unknown-unknown --release
cargo test --workspace
cd ../.. && npx playwright test        # P5c 落地后
```

网关侧先用 e2e 形态 A 起 `wss://localhost:8080`,浏览器忽略自签证书仅限测试环境;
生产必须正常 CA。

## 相关

- SDK 架构与 C ABI/绑定现状:[`../reference/sdk/overview.md`](../reference/sdk/overview.md)
- SDK 控制协议(wasm 壳同样实现):[`../reference/sdk/protocol.md`](../reference/sdk/protocol.md)
- 本地库边界(native 才有):[`../reference/sdk/local-store.md`](../reference/sdk/local-store.md)
