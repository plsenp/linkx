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

## 装配

`Server.New` 里的协议栈:

```go
std.New(addr, std.WithConnUpgrade(mux.Handler(mux.Config{
    WS: wsstream.UpgradeConn,
})))
codec.NewLengthField(codec.LengthFieldConfig{
    MaxPayload: 64 << 10,
    CmdSize:    1,
    SeqSize:    4,
})
```

裸 TCP 帧与 WebSocket 共用一个端口:前者首字节是长度字段,后者是 HTTP Upgrade,
由 mux 按首字节分流。

## 协议

帧头由 LengthField codec 负责(`|4B 总长|1B ver|1B cmd|4B seq|1B extLen|ext|payload|`),
payload 是 JSON。`Seq` 是连接内的请求关联号,重连后归零,**不要拿它做业务关联键**;
业务关联看 `cmid`。

| Cmd | 方向 | Payload | 说明 |
|---|---|---|---|
| 1 `Auth` | C→S | `{"token","device"}` | 必须是第一帧 |
| 2 `AuthOK` | S→C | 空 | |
| 3 `Send` | C→S | `{"conv","cmid","body"}` | body 是原始字节(JSON 里走 base64) |
| 4 `SendAck` | S→C | `{"cmid","seq","dup"}` | 回显 cmid |
| 5 `Ping` | C→S | 空 | |
| 6 `Pong` | S→C | 空 | 高优先级 |
| 7 `Error` | S→C | `{"code","msg"}` | 高优先级 |
| 8 `Push` | S→C | 预留 | 留给 pusher |
| 9 `Kick` | S→C | `{"code":"kicked"}` | 高优先级,随后排空关闭 |

高优先级帧走独立的小容量写队列,不被业务消息积压拖住(见 `gwx.WithPriority`)。

### 错误码与客户端动作

| code | 含义 | 客户端该做什么 |
|---|---|---|
| `unauthed` | 未认证就发了别的命令 | 先发 `Auth` |
| `auth-failed` | token 无效 | 换 token 重试;连接未断 |
| `bad-request` | payload 解析失败/缺字段/被 sequencer 拒绝 | 修 bug,别原样重发 |
| `timeout` | 等 seq 超时 | **原样重发同一条**,会命中去重拿回原 seq |
| `internal` | 下游故障 | 退避后重试 |
| `kicked` | 同 uid 同 device 顶号 | 不要立刻重连,否则两边互踢 |

`timeout` 是唯一需要"盲目重发"的:网关无法确定那条记录是否已经被分配 seq,
重发是安全的,不重发才可能丢消息。

## 认证

`Authenticator` 只把 token 换成 uid,不返回 device。uid 绝不能由客户端自报,
否则任何人都能冒充。

认证成功后调 `c.Bind(uid, device)`,由 gwx 负责:

- 同 uid 同 device 的旧连接被顶号(先发 `Kick` 再排空关闭);
- 登记到 Registry,后续 pusher 按 uid 找连接;
- 触发 `OnAuthed` 链;
- reaper 的 `AuthTimeout` 兜住一直不认证的连接。

`StaticTokens` 只用于开发联调:token 明文在配置文件里、不能吊销、没有过期。

## 超时语义

`Send` 返回错误时,Handler 会先回 `Error{code=timeout}`,然后**返回 error 让
gwx 关闭连接**。理由:这条记录可能已经进了 raw,继续处理后续帧会让客户端看到
的确认顺序与实际 seq 顺序错位。客户端重连后重发同一条,命中去重拿回原 seq。

这是 gwx `OnMessage` 契约要求的做法(见 gwx/conn.go 的 Handler 注释)。

## 当前边界

- **没有下行推送**。`CmdPush` 只占了个号。pusher 需要消费 kafka-seq,按
  `conv → 在线会话` 路由,属于独立进程。
- 没有限流、没有消息大小之外的配额检查(可以做成 gwx 中间件)。
- `Group`/广播等能力未实现。
- ingress 的 Kafka/NATS 只做了编译级 + 派发逻辑单测,没有端到端集成测试。

## 配置

见 `cmd/gateway/config.example.json`。`tokens` 不能为空,否则没人能认证。

## 测试

`gateway/gateway_test.go` 用 gwx 的 `gatewaytest` 内存引擎驱动,走的是与线上
相同的公开契约(OnOpen / OnFrame 串行 / OnClose 恰好一次),不监听 socket。
覆盖:未认证拒绝、认证失败保持连接、发送拿到 seq、dup 标志、超时关连接、
畸形 payload 不断连、Ping/Pong、顶号、多端不互踢、重认证拒绝、统计计数。
