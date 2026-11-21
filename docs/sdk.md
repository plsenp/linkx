# SDK

> 状态：**设计 v1，2026-11-19**。一期范围：Go + TypeScript 两套实现 + 一份语言无关的
> 契约测试；Admin 只做 Go 包的 API 面，后台系统不做。
>
> 这份文档解决的是「多个平台怎么共享同一套语义」。它不是 API 手册 —— 手册从代码和
> proto 生成，这份文档只写**代码里看不出来的决定**：哪些东西必须一致、哪些必须分开、
> 哪些语义一旦写错就会丢消息。

## 0. 结论

| 项 | 决定 | 一句话理由 |
|---|---|---|
| 形态 | **三个东西**：Client SDK、Admin SDK、契约测试 | 传输、身份、威胁模型全不同 |
| Admin 的位置 | 内网 Go 包，**绝不进客户端二进制** | 合并的代价是安装包里带一个能删任何人消息的能力 |
| 一期语言 | Go + TypeScript | TS 一套覆盖 Web / Electron / RN；Go 覆盖后台 / 桌面 / CLI / e2e |
| 一致性手段 | **契约测试**，不是共享代码、不是 FFI | 同步层几百行，重写成本低于 FFI 的构建与崩溃排查成本 |
| SDK 的核心 | L3 同步层：游标 / 缺口 / 去重 / 重发 / 顶号 | API 表面谁都会包；写错这几条就是丢消息 |
| 本地存储 | SDK 只管**会话索引 + 未确认队列 + 墓碑**，不管消息内容 | 未读数与排序每个 App 都会写错；全文索引与加密是业务 |
| 传输 | 长连接（TCP/TLS/WS/WSS）+ 少量 HTTP（导出下载） | 文件不走帧：帧上限 64KB |
| 交付语义 | at-least-once，per-conv 严格升序 | 落盘与交付不可能原子，选重复而不是丢失 |
| 不做 | 本地消息库、UI、E2E 加密、好友关系、离线推送 | 见 §12 |

---

## 1. 三个东西，不是一个

```
                 ┌──────────────────┐
业务 App ────────>│ Client SDK       │  多语言：Go / TS
（用户身份）      │ 长连接 + 少量HTTP │
                 └──────────────────┘
                 ┌──────────────────┐
内网后台 ────────>│ Admin SDK (Go)   │  只包 gRPC，凭证来自部署配置
（运营身份）      │ Ingress/Conv     │
                 └──────────────────┘
                 ┌──────────────────┐
两套 SDK 的 CI ──>│ 契约测试（JSON）  │  喂帧 → 断言交付序列
                 └──────────────────┘
```

| | Client SDK | Admin SDK | 契约测试 |
|---|---|---|---|
| 使用者 | 业务 App | 内部后台服务 / CLI / 运维脚本 | 两套 SDK 的 CI |
| 传输 | 长连接 + HTTP | gRPC（`IngressService` / `ConvService`） | 无 |
| 身份 | 用户 token，短期、可吊销 | 调用方令牌，来自部署配置 | — |
| 权限模型 | 会话成员 | 运营角色（尚未建模） | — |
| 部署位置 | 用户设备 | 内网 | CI |
| 代码归属 | `sdk/go`、`sdk/ts` | `sdk/admin` | `sdk/conformance` |

### 1.1 为什么 Admin 不能是 Client SDK 的一个模式

诱惑很具体：两边都是「对 linkx 做操作」，合并能省一套 proto 封装。代价也很具体：

1. **能力会跟着安装包走。** 一个 `AdminRevoke(conv, targetSeq)` 方法在 JS bundle 里，
   反编译出来就是调用路径 + 参数形状。服务端当然有鉴权，但攻击面从「内网 gRPC」
   变成「公网客户端 + 一个令牌」。
2. **误用不可避免。** 总会有业务图省事，用 admin 令牌初始化了一个客户端实例去
   「顺便做个管理功能」。只要 API 在同一个对象上，这个错误就不需要故意犯。
3. **两者的失败语义相反。** 客户端要「尽力而为 + 重连 + 补拉」；后台要「要么成功
   要么明确失败 + 审计」。混在一个客户端状态机里，会得到既不可靠也不可审计的东西。

**所以 Admin 的形态就是「一个 Go 包」，不是「SDK 的 admin 模式」。** 如果将来后台
要有 Web 界面，正确链路是：

```
浏览器 ──HTTP──> 你自己的后台服务(BFF) ──gRPC──> Admin SDK
                                                  ↑ admin 令牌只到这里
```

浏览器永远不该看到 admin 令牌。这条不是建议，是这一节存在的全部理由。

### 1.2 为什么用契约测试，而不是共享一份代码

跨平台共享同步逻辑有三条路，成本差一个数量级：

| 方案 | 一致性 | 构建产物 | 崩溃/异常 | 调试 | 引入的新语言 |
|---|---|---|---|---|---|
| 每语言原生 + 契约测试 | 由测试保证 | 各平台原生 | 原生异常 | 完整栈 | 无 |
| Rust core + uniffi/FFI | 代码级 | iOS xcframework(4 arch) + Android NDK(4 abi) + 桌面 6 target ≈ **14 个产物** | `panic` 跨 FFI 是未定义行为 | 栈断在边界 | Rust + 构建链 |
| Go core + gomobile | 代码级 | gomobile 已停止维护；iOS 仍需 cgo 静态库 | 同上 | 同上 | 无（但工具链自己维护） |

而 L3 同步层本身有多大？游标 + 缺口 + 去重 + 交付队列 + 重连恢复，**大约 400–600 行**。
这个体量下，重写四遍的总成本低于维护一条 14 个产物的构建链。

结论：**只有当同步层超过 ~5000 行，或者目标平台超过 4 个，FFI 才开始划算。**
真到那天，迁移路径是清楚的：把 L3 抽成独立模块，其他层不动。

### 1.3 契约测试反过来约束架构

契约测试的做法是「给 SDK 喂帧，断言它交付了什么」。这要求 SDK 在测试模式下能接受
**注入的假传输**：

```go
// 生产
c, _ := linkx.Dial(ctx, linkx.Options{URL: "wss://...", Token: provider})
// 测试
c, _ := linkx.NewForTest(linkx.TestOptions{Conn: fakeConn})
```

**所以 L0 传输层从第一天就必须是接口。** 这不是测试细节，是架构要求 —— 如果传输层
写死在 `Dial()` 里，整套契约测试就做不了，而它正是「两套实现不漂移」的唯一保障。

---

## 2. 分层

```
L4  Domain     Conversation / Message / Record / Outgoing / Merge
L3  Sync       游标 · 缺口补拉 · 去重 · 交付顺序 · 重连恢复 · 发送重试
L2  Session    连接生命周期 · 认证 · 帧seq↔请求关联 · 心跳 · 顶号
L1  Wire       LengthField 分帧 + protobuf 编解码
L0  Transport  TCP / TLS / WS / WSS
```

| 层 | 来源 | 是否各平台重写 | 出错的表现 |
|---|---|---|---|
| L4 | 手写 | 是（形状不同，语义相同） | 渲染错 |
| L3 | 手写 | **是，但必须行为一致** | 丢消息 / 乱序 / 重复 |
| L2 | 手写 | 是 | 连不上 / 假死 / 互踢 |
| L1 | **protobuf 生成 + 100 行分帧** | 否（生成） | 解析错，一眼可见 |
| L0 | 平台 API | 是 | 连不上 |

**只有 L3 需要契约测试死守。** L1 由代码生成保证，L0 由平台 API 保证，L2 的错误
在联调第一天就会暴露（连不上），只有 L3 的错误会在弱网、重连、后台恢复这几个
低频路径上才出现 —— 而那时候已经在用户手里了。

### 2.1 平台差异只落在 L0 和 L2

| 平台 | 传输 | 后台存活 | 本地存储 | 特殊约束 |
|---|---|---|---|---|
| Web | **仅 WS/WSS** | 标签页关闭即死 | IndexedDB | 无裸 TCP；`Page Visibility` 决定是否保活 |
| Android | TCP/TLS/WS | 前台服务可长跑，否则被杀 | SQLite / 文件 | Doze 模式会掐网络 |
| iOS | TCP/TLS/WS | 后台约 30s 后被挂起 | SQLite / 文件 | 必须靠离线推送唤醒，本期没有 |
| mac/win/linux | TCP/TLS/WS | 常驻 | SQLite / 文件 | 无 |

注意 Web 那条：**浏览器没有裸 TCP**，所以 WS 分支不是「可选优化」，是 Web 端的唯一路径。
Go SDK 也必须实现 WS 客户端，否则同一份契约在 Web 上无法验证。

### 2.2 分层纪律

- SDK **可以** import `proto/linkx/**`（协议的唯一定义）。
- SDK **不可以** import `gateway`、`ingress`、`conv`、`history` 等服务端包。
  一旦 import，SDK 就会开始依赖服务端的内部结构，而它要发给的是别人的 App。

---

## 3. 状态模型（这是 SDK 的全部价值）

### 3.1 两组状态

```go
// 全局
type State int
const (
    StateIdle State = iota
    StateConnecting
    StateAuthed
    StateReconnecting
    StateKicked    // 终态，不重连
    StateClosed    // 终态，主动关闭
)

// 每个会话
type ConvState struct {
    Conv        string
    LastSeq     int64   // 已交付给应用的最大 seq（连续，无空洞）
    MaxSeq      int64   // 已知存在的最大 seq（推送或 Dialogs），可能 > LastSeq
    LastReadSeq int64   // 自己读到哪
    Subscribed  bool    // 应用是否打开着这个会话（见 §3.6）
    Syncing     bool    // 正在补缺口
    Buffer      []Record// 补拉期间到达的推送，等补齐后合并交付
    Tombstones  map[int64]struct{} // 撤回目标 seq，持久化
    Partial     bool    // 向上还有历史未加载（只影响 UI"加载更多"）
}
```

`LastSeq` 和 `MaxSeq` 是两个概念，混成一个会出两类错：

| 字段 | 含义 | 推进方式 |
|---|---|---|
| `LastSeq` | 已经交付给应用的最后一个，**保证连续** | 只在交付后推进 |
| `MaxSeq` | 已知存在的最后一个（收到推送就算） | 收到就推进，不管连续性 |

缺口 = `MaxSeq > LastSeq`。未订阅的会话只推进 `MaxSeq`（§3.6），所以它会有
`MaxSeq > LastSeq` 的常态 —— 这不是异常，是「没人在看」。

### 3.2 交付语义：at-least-once，严格升序

**定义**：`OnRecord(conv, seq)` 被调用时，同一个 conv 的 seq 严格递增；同一个 seq
可能被调用两次（进程崩溃后重启），但绝不会跳过。

为什么不是 exactly-once：

| 做法 | 崩溃点 | 结果 |
|---|---|---|
| 收到就落盘，再交付 | 落盘后、交付前 | **丢消息**（应用永远看不到它） |
| 应用确认后落盘 | 应用处理完、落盘前 | 重复交付（可接受） |
| 交付后异步落盘 | 交付后、落盘前 | 重复交付（可接受） |

选第三种：**落盘永远滞后于交付**。代价是重启后可能重复投几条，应用按 `(conv, seq)`
幂等即可。反过来的代价是静默丢消息，而丢消息在生产上无法被发现 —— 用户只会说
「我明明看到过那条」。

### 3.3 游标只能滞后，不能超前

`LastSeq` 的定义是「已经交给应用的最大 seq」，不是「已经收到的最大 seq」，更不是
「服务端已知的最大 seq」。

一个具体的反例：如果 SDK 在把记录放进内部队列时就更新游标并落盘，那么进程在
「入队后、回调前」崩溃，重启后从新游标开始拉 —— 中间那几条永远不会被交付，而
服务端认为它们已经被消费了。**这个 bug 没有任何日志能暴露它。**

### 3.4 缺口处理

```
收到 push(conv, 105)，本地 LastSeq = 100
MaxSeq 无条件推进到 105（它只表示"存在"，不表示"连续"）

  105 <= LastSeq    → 重复，丢弃（自己发的消息也会推回来，见 §3.7）
  105 == LastSeq+1  → 直接交付，LastSeq = 105
  105 >  LastSeq+1  → 有缺口 101..104：
                        Syncing = true
                        Buffer = [105]
                        loop:
                          History(FORWARD, seq=LastSeq, limit=100)
                          ├─ 返回 101..103, has_more=false
                          │     → 还没到 MaxSeq：store 落后，不是错误
                          │       退避 100ms 重试（最多 5 次）
                          ├─ 返回 101..105
                          │     → 交付 101..105（去掉 Buffer 里的重复 105）
                          │       LastSeq = 105, Syncing = false
                          └─ 5 次仍补不齐
                                → 保持 Syncing，等下一次推送或超时重试
                                   **不能交付 105**（交付了破坏连续性）
```

三条关键约束：

1. **补拉期间不交付任何东西。** 包括补拉返回的、和同时到达的推送。全部进 `Buffer`，
   按 seq 合并去重后一次性交付。这是「乱序」唯一的来源，也是最容易写错的地方。
2. **空页不是错误。** store 与 pusher 是并行消费同一个 kafka-seq 的，客户端收到推送时
   那条消息可能还没落库（`e2e/client.go` 的 `historyUntil` 就是在容忍这条性质）。
   所以「拉到了但不够」只退避，不判定失败。
3. **seq 无空洞是前提。** `pushing.md` F2：同一 conv 内 seq 单调且无空洞。所以缺口
   一定能补齐，只是时间问题。如果哪天这个前提变了，这一节要重写。

### 3.5 打开一个会话

```
应用调 Subscribe(conv)

  有本地游标 LastSeq？
  ├─ 没有（冷启动 / 首次打开 / 换设备）
  │     History(BACKWARD, seq=0, limit=50)
  │     → 交付这 50 条（升序）
  │       LastSeq = MaxSeq = max(seq)   ← 之前没有 MaxSeq，首屏就是已知最大
  │       Partial = has_more
  │
  └─ 有游标
        n = 0
        loop:
          page = History(FORWARD, seq=LastSeq, limit=100)
          ├─ page 为空
          │     → 补完了（服务端在 LastSeq 之后没有更多记录）
          │       Syncing = false，转入实时
          ├─ page 非空
          │     交付 page（升序），LastSeq = page.max_seq
          │     n += len(page)
          │     └─ n > maxCatchUp(500)
          │           → 缺口太大：放弃这条连续链
          │             History(BACKWARD, 0, limit=50)
          │             交付首屏 → LastSeq = MaxSeq = max(seq)
          │             抛 CursorReset 事件（应用要清空本地列表重绘）
          └─ 补拉失败（超时/错误）→ 退避重试，最多 5 次 → 保持 Syncing
```

**「补到空页为止」而不是「补到某个 seq 为止」**：`MaxSeq` 会被后续推送继续推高，
用它做上界会在高频会话里永远追不上。空页是唯一稳定的终止条件。

**判定重置用「拉了多少条」而不是「gap 多大」**：单聊没有 `Dialogs`，拿不到服务端的
最大 seq，算不出 gap。而条数是补拉过程中自然得到的，两种会话都能用。

`CursorReset` 是有代价的设计：它意味着本地那条连续链断了。所以要显式抛事件，
而不是静默改游标 —— 应用需要知道「你手上的消息列表已经不连续了」。

为什么阈值是 500：按 100 条/页算是 5 个往返。超过这个量，用户等的是「打开会话」，
不如直接给他最新的 50 条，历史按需往上翻。

### 3.6 订阅：未打开的会话只记账，不拉正文

服务端把消息推给所有在线成员，SDK 不知道用户在看哪个会话。所以：

| 会话状态 | 收到 push 时 |
|---|---|
| 已订阅（用户打开着） | 走 §3.4 的交付流程：可能推进 `LastSeq` |
| 未订阅 | 只推进 `MaxSeq`，**不交付、不拉正文、不碰 `LastSeq`** |

这是电量与流量的分界线。一个 500 人的群里，用户只关心 2 个会话，剩下的 498 个
消息不该进 App 的内存。

代价是：打开一个很久没看的会话时可能有大缺口，由 §3.5 的 `maxCatchUp` 兜住。

**为什么未订阅时不动 `LastSeq`**：`LastSeq` 的契约是「从它往后的每一条都交付过」。
未订阅时不交付正文，所以它一步都不能动。但 `MaxSeq` 必须动，否则用户打开会话时
算不出有多少没看过，未读数会永远显示 0。

这个区分还解决了一个边界：未订阅时消息乱序到达（中间缺几条），`MaxSeq` 照样是
最大值，未读数照样对；打开时从 `LastSeq` 开始补，缺口自然被填上。

### 3.7 发送：一次调用，不是一次写

应用看到的是「发出去，最终成功或失败」。中间可能经历：写失败、重连、超时、重发、
命中去重。这些全部由 L3 吞掉。

```
应用 Send(conv, content)
  ├─ 生成 cmid（应用未提供时：uuid v4）
  ├─ 入未确认队列并落盘（顺序：先落盘，再发）
  ├─ 状态 Sending，应用可立即乐观渲染（用 cmid 占位）
  └─ 发帧，等帧头 seq 对应的 ack

ack 到达：
  ├─ SendAck{seq, dup}      → State=Sent，回调 OnSent(cmid, seq)，出队
  ├─ Error{BAD_REQUEST}     → 确定性失败，回调 OnSendFailed，出队（不重试）
  ├─ Error{CONTENT_REJECTED}→ 同上，用户改内容
  ├─ Error{MUTED/BLOCKED/…} → 同上，不重试
  └─ Error{TIMEOUT}         → 网关会主动断连（见 gateway/README「超时语义」）
                               SDK 标记待重发，主动断开重连，重连后原样重发

连接断开（非 KICK）：
  → 队列里所有 Sending 的项保持，重连后按入队顺序重发（同 cmid）
```

四条必须写死的：

1. **先落盘再发帧。** 反过来的话，进程在写成功后、落盘前崩溃，那条消息发出去了
   但重启后队列里没有 —— 应用的数据和服务端不一致，且无从发现。
2. **重发用同一个 cmid。** 这是唯一的幂等依据。`dup=true` 对应用而言就是成功，
   seq 是首次分配的值。
3. **`TIMEOUT` 必须当成「连接要断了」处理。** 网关在等 seq 超时时会先回 `Error` 再
   关闭连接（`internal/gateway/server.go` 的注释）。SDK 如果只把它当成一次普通错误，会在
   一条正在关闭的连接上继续发帧，然后全部写失败。
4. **未确认队列有上限（默认 1000 条）。** 超了直接拒绝新的 `Send` 并返回明确错误。
   无上限的队列在长时间离线时就是内存泄漏。

**推送包含发送者自己**（`pusher` 的收件人是全部活跃成员）。所以自己发的消息会先
收到 ack（有 seq、无 body），再收到 push（有 seq、有 body）。`seq <= LastSeq` 时丢弃
push 即可 —— §3.4 的第一条分支就是为它准备的。

### 3.8 撤回：墓碑必须持久化

SDK 交付的是**记录**，不是「合并后的视图」。合并规则以纯函数 + 墓碑表的形式提供：

```go
// Merge 把一个会话的记录列表合并成可渲染的消息列表。
// records 必须按 seq 升序。返回的列表里，被撤回的消息保留原位置、内容置空。
func Merge(records []Record, tombs Tombstones) []Visible

// Tombstones 是 target_seq 的集合。
type Tombstones interface {
    Has(targetSeq int64) bool
    Add(targetSeq int64)
}
```

四条规则（与 `business.md` 5.3 一致，这里只强调实现要点）：

1. 收到 `kind="revoke"`：`Add(target_seq)`，并交付这条撤回记录本身（它占一个 seq）。
2. 目标不在本地：只记墓碑，之后补到那条消息时再应用。
3. **永远不删原文、不清空它。** 服务端没删，客户端单方面删会让换设备重新拉历史时
   两台设备显示不一致。
4. 重复撤回：幂等。

**墓碑必须落盘。** 如果只放内存：应用重启后从游标往后拉（FORWARD），那条撤回记录
不会重放（它已经在游标之前），于是被撤回的消息重新显示成正常消息。这个 bug 只在
「收到撤回 → 重启 App → 往上翻」这条路径上出现。

### 3.9 已读与未读

未读数**不随推送下发**（`pushing.md` 6.5 已定）。SDK 算：

```
Unread = max(0, MaxSeq - LastReadSeq)
```

用 `MaxSeq` 而不是 `LastSeq`：未订阅的会话里 `LastSeq` 是停着的（§3.6），拿它算
未读会永远得 0。`MaxSeq` 才是「这个会话里现在有多少条」。

两个输入各自从哪来：

| 输入 | 来源 | SDK 的动作 |
|---|---|---|
| `MaxSeq` | 推送（最准）或 `Dialogs`（`conv_seq`，最多落后 4s） | 收到推送立刻推进 |
| `LastReadSeq` | 本地状态 + `MarkRead` 应答 | 自己读完立刻置为 `MaxSeq`，再异步上报 |

`MarkRead` 的三个要点：

1. **只前进不后退**（服务端 `GREATEST`），所以并发上报无需加锁。
2. **Ack 返回的是落库值，可能比请求大**（另一台设备读得更远）。SDK 必须以 ack 为准。
3. 失败**不断连接**，重试即可 —— 已读是尽力而为的状态上报。

`Dialogs()` 只包含群会话（单聊没有「加入」动作，服务端没有记录）。所以：
- 群：`Dialogs` 返回列表 + `seq`，用来校准 `MaxSeq`。
- 单聊：会话列表由 SDK 的 `ConvIndex` 维护（它见过哪些 conv），服务端不提供。

### 3.10 顶号

收到 `KICK`：**不重连**，进入 `StateKicked`，抛事件给应用。

自动重连会让两台设备互踢到死 —— 这是最典型的「加个重试就好了」导致的线上事故。

`device` 的取值约定（影响谁踢谁）：

```
<platform>:<install_id>
platform   = web | ios | android | mac | win | linux
install_id = 安装时生成的 uuid，本地持久化
```

同一 `(platform, install_id)` 才互踢。所以：
- 同一个浏览器的两个标签页 → 同一 `install_id`（localStorage）→ 互踢，符合「单端单连接」。
- 手机和网页 → 不同 device → 同时在线，互不干扰。

`install_id` 丢了（清缓存/重装）表现为「旧连接不会被踢」，要靠服务端的连接回收兜住。

---

## 4. 连接、认证、传输

### 4.1 状态机

```
        ┌──────────┐  Dial   ┌────────────┐ AUTH_OK ┌────────┐
        │  Idle    │────────>│ Connecting │────────>│ Authed │
        └──────────┘         └────────────┘         └────────┘
                                   │ 失败                 │
                                   v                     │ 断开
        ┌────────┐   KICK   ┌──────────────┐<───────────┘
        │ Kicked │<─────────│ Reconnecting │  退避 1s→30s
        └────────┘          └──────────────┘
                                   │ Close()
                                   v
                             ┌────────┐
                             │ Closed │
                             └────────┘
```

`Reconnecting` 期间：所有在途请求**不失败**（除非超过各自的超时），而是等新连接上
重发。这是「用户点了发送，电梯里断网了，出电梯后消息发出去了」的实现基础。

### 4.2 心跳

| 参数 | 默认 | 理由 |
|---|---|---|
| 间隔 | 30s | 移动网络 NAT 映射通常 3–5 分钟超时，30s 有 6 倍余量 |
| 判定死亡 | 90s 无 PONG | 3 个周期。更短会在弱网误杀，更长会让半开连接挂太久 |
| 实现 | **独立协程/定时器** | 业务回调阻塞不能饿死心跳 |

第 3 条是重点：如果 PING 和消息回调在同一个循环里，应用在回调里做一次同步 IO
（读数据库、拼图片），心跳就会迟到，然后连接被判死，然后重连，然后更慢。**心跳必须
和业务路径完全隔离。**

服务端把 `PONG` 放在高优先级写队列（`internal/gateway/server.go` 的 `serverOptions` → `gwx.WithPriority`），
所以 PONG 延迟可以直接当 RTT 观测值。

### 4.3 重连退避

```
1s, 2s, 4s, 8s, 16s, 30s, 30s, ...   ±20% 抖动
```

不重连的三种情况：

| 情况 | 动作 |
|---|---|
| `KICK` | 终态，抛事件 |
| `UNSUPPORTED_PROTO` | 终态，提示升级 App。重试只会拿到同样的错误 |
| `Closed`（主动） | 终态 |

`AUTH_FAILED` **要重连**，但只调一次 `TokenProvider` 换新 token。连续两次拿同一 token
还是失败，按 `UNSUPPORTED_PROTO` 处理（配置错了，重试无意义）。

### 4.4 TokenProvider

```go
type TokenProvider func(ctx context.Context) (token string, err error)
```

SDK 不签发、不缓存、不解析 token。只在两个时刻调用：

1. 每次建立连接前（每次都要，因为 token 可能已经轮换）。
2. 收到 `AUTH_FAILED` 时（一次）。

**TokenProvider 的实现就是调认证服务**：linkx 不签发、不续期、不吊销
token —— 那三件事归独立的认证服务（边界已在服务端落地，契约见
`proto/linkx/auth/v1/auth.proto`）。客户端接入的完整链路是：

```
客户端 ──取 token──> 认证服务
客户端 ──AuthRequest{token}──> 网关 ──Verify──> 认证服务
```

SDK 与认证服务之间是 HTTP 还是 gRPC、token 是 JWT 还是不透明票据，
都是认证服务与业务 App 之间的事，linkx 只看到字符串。

### 4.5 传输与 URL scheme

| URL | 传输 | 用在哪 |
|---|---|---|
| `tcp://host:port` | 裸 TCP | 内网、测试 |
| `tls://host:port` | TCP + TLS | 移动端、桌面（首选） |
| `ws://host:port` | WebSocket | 开发 |
| `wss://host:port` | WebSocket + TLS | **Web 唯一选项**、移动/桌面可选 |

网关的 `std` 引擎用首字节嗅探把 TLS / WS / 裸帧分流到同一个端口（`mux`），所以四种
URL 指向同一个地址是成立的。**网关现在强制 TLS**：配了证书后 `std.WithTLS` 把
`tls.NewListener` 包在最外层，明文连接在握手阶段就被关掉（`internal/gateway/README.md`
的「TLS」一节）。所以 `tls://` 与 `wss://` 是唯一可用的两种，`tcp://` / `ws://`
只在没配证书的开发环境里成立。

### 4.6 WS 必须流式解析（最容易踩的坑）

服务端把 WS 当成**字节流**，不是消息流（`gwx/transport/wsstream` 包注释）：

> `Read` 跨 message 边界连续返回字节。message 边界对上层不可见：写侧怎么切，
> 读侧拼回来就是同一个字节流。

而且服务端的写侧会**攒批**：一次 `Write` = 一条 WS binary message，而这一条 message
里可能有**多条帧**（`std` 的 writeBatch）。

所以客户端必须这样解析：

```
收到一条 WS message（N 字节）
  → 追加到环形缓冲
  → loop:
      if 缓冲长度 < 4: break
      total = BE32(前4字节)
      if 缓冲长度 < total: break        ← 半个帧，等下一个 message
      解出完整帧，消费 total 字节
```

**「一条 WS message = 一个帧」是错的**，它会在服务端攒批时随机崩掉，而且只在有并发
写入时出现。这条必须写进两个实现的代码注释里。

---

## 5. API 形状

两边的形状不同，语义相同。这不是妥协，是语言习惯：Go 用阻塞回调表达反压，
JS 用 `await` 表达。

### 5.1 Go

```go
type Options struct {
    URL    string
    Token  TokenProvider
    Device string          // "<platform>:<install_id>"
    Store  Store           // 游标、未确认队列、墓碑；nil 用内存实现
    OnRecord func(*Record) // 串行调用，阻塞即反压
    OnState  func(State)
    OnKick   func(reason string)
    OnSent   func(cmid string, seq int64, err error)
    Logger   *slog.Logger
    // 调优（零值取默认）
    HeartbeatInterval time.Duration // 30s
    DeadAfter         time.Duration // 90s
    MaxCatchUp        int           // 500
    MaxPendingSends   int           // 1000
}

func Dial(ctx context.Context, o Options) (*Client, error)

func (c *Client) Send(ctx context.Context, conv string, content *msgv1.Content, opts ...SendOption) (*Outgoing, error)
func (c *Client) Revoke(ctx context.Context, conv, cmid string, targetSeq int64) (seq int64, err error)
func (c *Client) Subscribe(conv string) error
func (c *Client) Unsubscribe(conv string)
func (c *Client) History(ctx context.Context, conv string, dir Direction, seq int64, limit int) (*Page, error)
func (c *Client) MarkRead(ctx context.Context, conv string, seq int64) (lastSeq int64, err error)
func (c *Client) Reads(ctx context.Context, conv string, uids []int64) ([]*readv1.ReadState, error)
func (c *Client) Dialogs(ctx context.Context) ([]*readv1.Dialog, error)
// 会话管理(CMD_CONV_OP)。actor 由网关从连接填,客户端没有自报字段。
// 状态变化通过 OnRecord 里的 conv_event 到达 —— 方法只保证「操作被受理」。
func (c *Client) CreateConv(ctx context.Context, convID string) error
func (c *Client) AddMember(ctx context.Context, conv string, uid int64) error
func (c *Client) RemoveMember(ctx context.Context, conv string, uid int64) error
func (c *Client) LeaveConv(ctx context.Context, conv string) error   // 语义糖,= RemoveMember(conv, self)
func (c *Client) DissolveConv(ctx context.Context, conv string) error
func (c *Client) Export(ctx context.Context, req ExportRequest) (*ExportTask, error)
func (c *Client) Close() error

type Outgoing struct {
    Cmid string
    Conv string
}
func (o *Outgoing) State() SendState             // Sending / Sent / Failed
func (o *Outgoing) Wait(ctx context.Context) (int64, error)  // 等到 ack 或确定性失败
```

`Send` 立即返回：消息先落盘、后发帧，应用可以马上用 `Cmid` 占位渲染。
`Wait` 是给「必须确认后才继续」的场景用的（例如转账消息）。

### 5.2 TypeScript

```ts
const client = new Client({
  url: 'wss://gw.example.com',
  token: async () => await fetchToken(),
  device: `web:${installId}`,
  store: new IndexedDBStore(),
})

client.on('state', (s) => {})
client.on('kick', (reason) => {})
client.on('send', ({ cmid, seq, error }) => {})

await client.connect()

// 消息流用异步迭代器：天然反压，应用处理慢就自然变慢
for await (const rec of client.records()) {
  render(rec)
}

const out = await client.send(conv, { text: { text: 'hi' } })
await out.wait()
```

`client.records()` 返回 `AsyncIterable<Record>`。**不要**用 EventEmitter 发消息：
EventEmitter 没有反压，应用处理慢了 SDK 只能在内存里堆，堆到 OOM。

### 5.3 两边必须一致的语义（契约测试覆盖的就是这些）

| 语义 | 不因语言改变 |
|---|---|
| 同一 conv 的 seq 严格递增 | ✅ |
| 缺口期间不交付 | ✅ |
| 重复 seq 丢弃 | ✅ |
| 重发用同 cmid | ✅ |
| KICK 后不重连 | ✅ |
| 未知 Cmd 忽略 | ✅ |
| 撤回墓碑持久化 | ✅ |
| `MarkRead` 以 ack 为准 | ✅ |

API 名字、事件名、错误类型可以不同。

---

## 6. 持久化

### 6.1 存什么

| 数据 | 存 | 大小量级 | 丢了会怎样 |
|---|---|---|---|
| `ConvState.LastSeq` | ✅ | 每会话 8B | 重连后重复拉，或丢消息（若超前） |
| `ConvState.MaxSeq` | ✅ | 每会话 8B | 未读数变 0；打开会话时以为没缺口 |
| `ConvState.LastReadSeq` | ✅ | 每会话 8B | 未读数错，红点回来 |
| 墓碑 `map[target_seq]` | ✅ | 每撤回 8B | 重启后被撤回的消息复活 |
| 未确认发送队列 | ✅ | 每条 body + cmid | 应用以为发了，实际没发 |
| 会话索引（conv → 摘要/未读） | ✅ | 每会话 ~100B | 会话列表要重建 |
| 消息正文 | ❌ | MB 级 | 应用自己的存储 |
| 联系人 / 群成员 | ❌ | — | 服务端或应用 |

单条上限：SDK 只管索引，不管正文，所以 1000 个会话的内存占用在 100KB 量级。

### 6.2 接口

```go
// Store 是 SDK 唯一的持久化依赖。三个 key 空间，互不干扰。
type Store interface {
    // 游标：conv → (last_seq, last_read_seq)
    LoadCursors(ctx context.Context) (map[string]Cursor, error)
    SaveCursor(ctx context.Context, conv string, c Cursor) error

    // 未确认发送队列，按入队顺序
    LoadPending(ctx context.Context) ([]Pending, error)
    AppendPending(ctx context.Context, p Pending) error
    RemovePending(ctx context.Context, cmid string) error

    // 墓碑：conv → target_seq 集合
    LoadTombstones(ctx context.Context, conv string) ([]int64, error)
    AddTombstone(ctx context.Context, conv string, targetSeq int64) error
}
```

三个实现：

| 实现 | 用于 | 说明 |
|---|---|---|
| `MemStore` | 测试、契约测试 | 不持久化，进程退出即丢 |
| `FileStore` | Go 桌面 / CLI | 单文件 JSON + 原子 rename；写入去抖 200ms |
| `IndexedDBStore` | TS / Web | 三个 object store；也可换 `localStorage`（小数据量） |

写入策略：**去抖批量写**。游标每条消息都变，逐条 fsync 会把磁盘打满。做法是内存里
改、200ms 合并写一次，`Close()` 时强制 flush。崩溃时最多丢 200ms 的游标推进 ——
代价是重启后重复交付最近几条，符合 §3.2。

### 6.3 为什么 SDK 不做消息库

三条界限：

1. **SDK 不存正文。** 存了就要处理配额、压缩、加密、迁移、清理 —— 那是一个数据库
   产品，不是 SDK。
2. **SDK 不做全文搜索。** 需要搜索的应用自己选 SQLite FTS / IndexedDB 索引。
3. **SDK 只保证「记录到达的顺序」，不保证「你存下来的顺序」。**

反过来，SDK 必须管会话索引与未读，因为这两件事每个 App 都会写错，而且错了不会崩，
只会显示一个错的数字。

---

## 7. 契约测试

### 7.1 形状

一份 JSON，两个 runner（Go / TS），同一套断言。

```json
{
  "name": "缺口期间暂停交付，补齐后按序交付",
  "steps": [
    { "do": "connect", "uid": 1001 },
    { "do": "subscribe", "conv": "c1" },
    { "do": "recv_push", "conv": "c1", "seq": 1, "text": "a" },
    { "do": "expect_deliver", "conv": "c1", "seq": 1 },
    { "do": "recv_push", "conv": "c1", "seq": 5, "text": "e" },
    { "do": "expect_no_deliver", "ms": 100 },
    { "do": "expect_request", "cmd": "CMD_HISTORY", "direction": "FORWARD", "seq": 1 },
    { "do": "reply", "cmd": "CMD_HISTORY_RESULT", "seqs": [2, 3, 4, 5] },
    { "do": "expect_deliver", "conv": "c1", "seq": 2 },
    { "do": "expect_deliver", "conv": "c1", "seq": 3 },
    { "do": "expect_deliver", "conv": "c1", "seq": 4 },
    { "do": "expect_deliver", "conv": "c1", "seq": 5 },
    { "do": "expect_no_deliver", "ms": 100 }
  ]
}
```

`expect_request` 是**出站断言**：SDK 必须发出一帧 `CMD_HISTORY`，参数匹配。没有它，
实现可以选择「不补拉，直接交付 5」，断言 `expect_deliver 2` 会失败 —— 但失败原因
是「没拉」还是「拉错了方向」，日志里看不出来。出站断言让失败可定位。

### 7.2 必须覆盖的用例

| # | 用例 | 抓什么 bug |
|---|---|---|
| 1 | 正常收推 → 按序交付 | 基本路径 |
| 2 | 重复 push → 只交付一次 | 去重 |
| 3 | 乱序 push（5 先到，1–4 后到）→ 按序 | 交付队列 |
| 4 | 缺口 → 发 FORWARD 请求 → 补齐后交付 | 补拉触发 |
| 5 | 补拉空页 → 退避重试 → 补齐 | 把「store 落后」当错误 |
| 6 | 补拉期间的新 push → 不直投 | 乱序的第一来源 |
| 7 | 未订阅会话的 push → 只推进 MaxSeq、unread+1、不交付 | 订阅语义 |
| 7b | 未订阅 → Subscribe → 从 LastSeq 补齐再交付 | 打开时的补拉 |
| 8 | 冷启动 → BACKWARD → 游标=首屏 max | 首屏游标 |
| 9 | 大缺口 → CursorReset 事件 | 跳变可见 |
| 10 | 重连 → 对已订阅会话补拉 | 重连恢复 |
| 11 | 发送 → ack → 出队 | 基本发送 |
| 12 | 发送超时（TIMEOUT）→ 断连 → 重连 → 同 cmid 重发 | §3.7 第 3 条 |
| 13 | 重发返回 dup=true → 视为成功 | 幂等 |
| 14 | KICK → 终态、不再发 AUTH | 互踢 |
| 15 | 未知 Cmd → 忽略、计数、不崩 | 前向兼容 |
| 16 | 撤回目标不在本地 → 记墓碑 → 补到后应用 | 墓碑 |
| 17 | 撤回后重启 → 墓碑仍在 | 墓碑持久化 |
| 18 | MarkRead ack 返回更大值 → 以 ack 为准 | 多端已读 |
| 19 | 帧被拆在两个 WS message 里 | §4.6 |
| 20 | 一条 WS message 里有 3 个帧 | §4.6 |

### 7.3 跑法

```
sdk/conformance/cases/*.json      用例
sdk/conformance/go/runner_test.go  go test
sdk/ts/conformance.test.ts         vitest
```

两个 runner 读同一份 JSON。CI 里两边都跑，任何一边红就说明实现漂了。

---

## 8. Admin SDK

### 8.1 边界

- 形态：Go 包，`sdk/admin`，import 到内网服务里。
- 传输：gRPC，复用 `internal/caller` 的令牌（`DialOptions(name, token)`）。
- 不做：登录、会话、UI、浏览器支持。
- **必填 `operator`**：每个写操作都要带「谁在操作」，因为审计是后台的第一性需求。

```go
type Client struct{ /* ... */ }

func Dial(ctx context.Context, o Options) (*Client, error)   // o.CoreAddr, o.Token, o.Operator

func (c *Client) RevokeMessage(ctx context.Context, req RevokeRequest) error
func (c *Client) CreateConv(ctx context.Context, req CreateConvRequest) (convID string, err error)
func (c *Client) AddMember(ctx context.Context, conv string, uids []int64) error
func (c *Client) RemoveMember(ctx context.Context, conv string, uids []int64) error
func (c *Client) MuteMember(ctx context.Context, conv string, uid int64, until time.Time) error
func (c *Client) SetRole(ctx context.Context, conv string, uid int64, role convv1.ConvRole) error
func (c *Client) TransferOwner(ctx context.Context, conv string, to int64) error
func (c *Client) BanUser(ctx context.Context, conv string, uid int64) error
func (c *Client) UnbanUser(ctx context.Context, conv string, uid int64) error
func (c *Client) DissolveConv(ctx context.Context, conv string) error
```

### 8.2 现有能力对照

| 后台要做的事 | 现有 RPC | Admin SDK |
|---|---|---|
| 撤回被举报的消息 | `IngressService.AdminRevoke` | ✅ |
| 建群 / 解散 | `ConvService.CreateConv` / `DissolveConv` | ✅ |
| 加人 / 踢人 | `AddMember` / `RemoveMember` | ✅ |
| 禁言 / 解禁 | `MuteMember` | ✅ |
| 设角色 / 转让群主 | `SetRole` / `TransferOwner` | ✅ |
| 封禁用户 | `BanUser` / `UnbanUser` | ✅ |
| **查群成员** | **没有 RPC** | ❌ 只能直连 PG |
| **查一条消息的内容** | **没有 RPC** | ❌ |
| **按用户/时间/关键词检索消息** | **没有 RPC** | ❌ |
| **查审计流水** | **没有 RPC**（bizevent 只写不读） | ❌ |

后四行**不做假接口**。SDK 里不出现 `SearchMessages` 这样的方法，直到服务端有它 ——
一个返回 `ErrNotImplemented` 的方法比没有这个方法更糟，因为它会让调用方以为
「只是没配好」。

### 8.3 已知缺陷

`HANDOVER.md` 待办 1：`ConvService` 的 `actor_uid` 仍然自报，令牌只证明「调用方是谁」，
不证明「它代表谁」。Admin SDK 把 `operator` 做成必填参数只是让这个自报更显眼，
没有解决它。真正的解法是一张「谁能代表谁」的权限表，属于权限系统。

---

## 9. 服务端缺口（SDK 视角）

按「没有它客户端能不能用」排序。

| # | 缺口 | 现状 | 没有它的后果 | 优先级 |
|---|---|---|---|---|
| 1 | ~~**网关 TLS**~~ | ✅ 已实现：`std.WithTLS` 强制整条监听链路，明文连接在握手阶段被关 | — | 完成 |
| 2 | ~~**token 签发/续期/吊销**~~ | ✅ 边界已定：linkx 不签发不吊销，`authclient` 调独立认证服务（`proto/linkx/auth/v1`），SDK 的 `TokenProvider` 就是调认证服务 | — | 完成 |
| 3 | ~~**建群/加人的客户端协议**~~ | ✅ 已实现：`CMD_CONV_OP`（oneof：create/add/remove/dissolve），actor 由网关填，mute/role/transfer 的 oneof 编号已预留 | — | 完成 |
| 4 | ~~**媒体上传**~~ | ✅ 已实现：独立 `cmd/media` 进程（HTTP），`PUT /v1/media/{kind}` 签发相对路径 url，`GET` 服务端代理下载。类型由服务端按 magic bytes 判定；下载不校验会话成员（转发契约，e2e 有用例固定） | — | 完成 |
| 5 | **离线推送（APNs/FCM）** | 只有在线推送 | App 被杀后收不到任何东西 | P1 |
| 6 | ~~**已读回执的推送**~~ | ✅ 已实现：MarkRead 落库后经 NATS 发回执事件，pusher 推给单聊对方（`kind="read"`，**不占 seq**）；群聊不推（显式决策）；丢失由 GetReads 拉取兜底 | — | 完成 |
| 7 | ~~**消息检索 / 成员查询**~~ **已完成** | `AdminService`(独立端口 + 密钥):跨会话消息检索、成员/会话反查 | 后台不再直连 PG | ~~P1~~ ✅ |

四个 P0 已全部落地。SDK 的媒体 API 对应关系：`MediaUpload(kind, r)` 调
`PUT /v1/media/{kind}`，返回的 `url` 直接填进 `Content`；下载就是普通 HTTP
GET，url 拼上部署域名即可。鉴权与长连接共用同一个 token —— 这正是设计里
预告过的「同一个 token 体系」。

---

## 10. 分期

| 阶段 | 内容 | 依赖 | 验收 |
|---|---|---|---|
| **S1** | Go SDK：连接（TCP/WS）、认证、发送、推送、历史、游标补拉 | 无 | e2e 的主套件改用 SDK 重跑一遍 |
| **S2** | 契约测试（20 条）+ Go runner | S1 | 20 条全绿 |
| **S3** | TS SDK：同 S1 的能力 | S2 | 同一份 JSON 全绿 |
| **S4** | Admin SDK（Go） | 无 | 后台撤回 + 建群 + 加人跑通 |
| **S5** | 服务端缺口 3–4（建群协议 / 媒体上传） | — | 见 §9 |

S1 的关键判断：**不追求功能全，追求语义对。** 只做「发送 + 接收 + 游标补拉」，
但把 §3 的每一条都做对，比做十个 API 而游标是错的更有价值。

S1 复用 e2e 的一个现实好处：`e2e/client.go` 已经是一份可用的协议实现（虽然它是
测试风格、直接 `fatal`），S1 相当于把它重写成库，同时补上它没有的东西（重连、
游标、落盘）。**但不要直接搬**：那份代码是「测试客户端」，它的 `takePending` 线性
扫描、`drain` 丢帧这些做法在 SDK 里都是错的。

---

## 11. 未决

1. **`Records()` 的缓冲上限**。异步迭代器慢于网络时，SDK 内部要缓冲。上限多少、
   超了是阻塞读 socket（反压到网络）还是丢弃（破连续性）？倾向阻塞，但阻塞会让
   心跳发不出去 —— 除非心跳在独立协程（§4.2 已要求）。需要在 S1 里实测。
2. **`CursorReset` 的阈值 500 是拍的**。真实用户行为（多久不看一个群）没有数据。
3. **React Native 的 WS 是否稳定支持 binary**。RN 的 `WebSocket` 实现各平台不同，
   可能需要 `react-native-fast-ws` 之类的替代。S3 第一步就要验证，否则 TS SDK
   覆盖不了移动端。
4. **多账号**。当前设计是「一个 Client 实例 = 一个账号」，多账号 = 多个实例。
   实例之间共享 Store 时要按 uid 分 key 空间，否则游标会串。
5. **`Dialogs` 不含单聊**，所以单聊的会话列表完全靠 SDK 的 `ConvIndex` 重建。
   换设备登录时，单聊列表怎么恢复？现在的答案是「拉不到」，需要一个
   `ListConvs(uid)` 之类的服务端能力。
6. **协议版本 2 的兼容策略**。`AuthRequest.proto` 已经预留，但「老 SDK 遇到新
   服务端」和「新 SDK 遇到老服务端」的具体行为没定义。现在的答案只有
   「未知 Cmd 忽略」和 `UNSUPPORTED_PROTO` 拒连。
