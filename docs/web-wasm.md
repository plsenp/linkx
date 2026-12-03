# Web / WASM(P5)可行性评估

> 状态:2026-11-26 评估完成,**未实施**。结论:传输层与网关前置已就绪,
> 剩余工作是 wasm 壳 + JS 胶水 + 浏览器测试,建议单独排期(≈2 周),
> 不阻塞 oax 接入。

## 一句话结论

`linkx-core` 是 Sans-I/O 状态机,可以直接编译到 `wasm32-unknown-unknown`
(实测 1.5s 通过);网关**已经**支持 WebSocket(`wss://host:8080`,单端口
mux 按首字节嗅探,实测 101 Switching Protocols)。所以 Web 端不需要改
网关协议,只差一个 wasm 壳和浏览器侧的 I/O 胶水。

## 已验证的事实

| 验证 | 结果 |
|---|---|
| `cargo build -p linkx-core --target wasm32-unknown-unknown --release` | ✅ 通过(无平台依赖) |
| 网关门 WebSocket Upgrade(TLS) | ✅ `HTTP/1.1 101 Switching Protocols` |
| 协议栈复用 | ✅ WS 与裸 TCP 共用同一端口、同一 LengthField 帧语义 |

网关侧链路(`internal/gateway/server.go`):

```
std(单端口监听) → mux(首字节嗅探) → wsstream(WS 握手) → LengthField 分帧
```

`wsstream` 把 WS 会话降级成字节流 `net.Conn`:读跨 message 边界连续返回字节,
写一次调用 = 一条 binary message,文本 message 视为协议错误。这和浏览器的
WebSocket 语义对称,JS 侧把收到的每条 message 追加进缓冲区即可。

## 架构

```
浏览器
  JS 胶水(TS)
    ├─ WebSocket(wss)→ 网关 mux → wsstream → 同一份 Frame
    ├─ 定时器:core ScheduleTimer → setTimeout → TimerFired
    ├─ 可见性:visibilitychange → Background/Foreground
    └─ 存储:仅 sessionStorage 保存同步状态;不建本地消息库
  wasm 壳(linkx-core 的 wasm-bindgen 导出)
    ├─ start() / post(Request字节) 
    ├─ on_data(SocketData) / on_connected / on_closed
    └─ next_reply() → Reply 字节
```

与 native 壳的对应关系:wasm 壳只做"状态机 + 编解码",I/O 全在 JS。
这与 native 壳的分工一致(native 壳用 tokio 做 I/O,wasm 用浏览器 API)。

## 与 native 壳的差异

1. **传输**:WS message 边界 ≠ 业务帧边界。JS 侧把收到的 message 顺序拼接,
   交给 `on_data`;core 的 `inbuf` 已经处理半帧/粘帧,无需改。
2. **本地消息库:Web 不做**。浏览器没有 SQLite,而 sdk.md 已确认 Web
   **只把同步状态放 `sessionStorage`、不建消息库**;消息类 `StoreCmd` /
   `QueryMessages` 在 Web 返回 Unsupported。不要再按 IndexedDB 方案实现。
3. **定时器**:core 输出 `ScheduleTimer{id,generation,after_ms}`,
   JS 用 `setTimeout` 转发,到点回灌 `TimerFired{id,generation}`。
   过期 generation 由 core 自己丢弃,与 native 壳同一套语义。
4. **可见性**:`document.visibilitychange` → `Background`/`Foreground`
   (暂停心跳/死链计时,回前台立即重连)。
5. **随机数/cmid**:cmid 由宿主(业务层)生成,core 不需要随机数源。

## 工作量拆分(≈2 周)

| 项 | 内容 | 估时 |
|---|---|---|
| **P5a wasm 壳** | `crates/wasm` + wasm-bindgen 导出(post/on_data/next_reply/start),与 C ABI 同构;`crate-type=["cdylib"]` | 2–3 天 |
| **P5b TS 胶水** | WS 字节流拼接、定时器、可见性、sessionStorage 同步状态、重连 | 3–4 天 |
| **P5c 浏览器验证** | Playwright 起页面连 e2e 网关:登录/收消息/发消息/断线重连;TLS 自签处理 | 2–3 天 |
| **P5d parity** | native ↔ wasm 的契约帧对拍(同一组 Request/Reply 字节),复用 `sdk/spec` | 2 天 |
| **P5e 体积与文档** | wasm 体积预算(历史测量:core 50KB raw/20KB gzip)、使用文档 | 1–2 天 |

## 风险与待确认

- **WS 帧 vs LengthField 的客户端侧对称**:服务端 `wsstream` 已有实现(
  Go),JS 侧按"读拼字节流、写一条 message 一次"对齐即可;需要一份
  JS ↔ Go 的对称性测试(复用 e2e 网关)。
- **Origin/CORS 校验**:浏览器 WS 握手带 `Origin`;网关当前不校验
  (移动端不发送 Origin)。上 Web 前建议在 wsstream 增加可选 Origin 白名单
  (部署配置),否则任意网站可建连(仍需 token 才能 AUTH,风险有限但应显式)。
- **移动浏览器后台**:WS 会被系统挂起;依赖重连 + 重放(与移动端一致),
  不需要新机制。
- **sessionStorage 的边界**:同步状态同样是明文,且随标签页关闭丢失;
  Web 不承担本地历史,历史走远端 `History` 或冷导出。

## 结论

P5 的前置(状态机可移植、网关 WS 入口)已经就绪,剩余是纯客户端胶水工作。
建议在 oax 接入落地后再排期;届时优先做 P5a+P5b+P5c(能收发即可),
P5d parity 与 P5e 体积优化随后。
