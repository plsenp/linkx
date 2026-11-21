# sdk/go —— 服务端接入(Go)

可信后端(OA、内部服务、bot)调用 linkx 的 Go SDK。设计见
[`docs/sdk.md`](../../docs/sdk.md) §1/§3。

**不包含**长连接与客户端状态机(那在 Rust 内核里),**也不包含**管理接口
(AdminService 走独立端口/独立令牌,见 `internal/adminclient`)。

## 快速开始

```go
c, err := server.Dial(ctx, server.Options{
    Addr:   "core:9090",
    Caller: server.Caller{Name: "oa", Token: os.Getenv("LINKX_TOKEN")},
})
if err != nil { return err }
defer c.Close()

// 以 bot 身份发一条卡片消息(cm_id 是幂等键,重试安全)
ack, err := c.SendAsService(ctx, &ingressv1.SendAsServiceRequest{
    AsUid: botUID, Device: "oa-bot", Conv: convID, Cmid: cmid,
    Body: contentBytes, // linkx.msg.v1.Content 的序列化字节
})
if be, ok := server.AsBusinessError(err); ok {
    // 业务拒绝:不要重试,按 be.Code 提示用户
} else if err != nil {
    // 传输/内部错误:server.Retryable(err) 决定是否退避重试
}
_ = ack // ack.Seq / ack.Dup
```

群管理:`CreateConv / AddMember / RemoveMember / DissolveConv`;
历史与已读:`HistoryList / MarkRead / GetReads / ListDialogs`;
未封装的新 RPC 通过 `c.Ingress() / c.Conv() / c.History() / c.Read()` 拿生成客户端。

## webhook 验签(OA 接收 linkx 回调)

```go
v := webhook.NewVerifier(os.Getenv("LINKX_WEBHOOK_SECRET"))
if err := v.Verify(r.Header, body, time.Now()); err != nil { // 防伪造 + 防重放
    http.Error(w, "bad signature", http.StatusUnauthorized); return
}
ev, err := webhook.ParseCardAction(body)
// 必须按 ev.EventID(=cmid) 做幂等,且不得信任 Payload 里的审批结论。
```

## 错误模型

| 错误 | 判定 | 处置 |
|---|---|---|
| `*server.BusinessError` | `server.AsBusinessError` | 不重试,按 `Code` 映射 UI |
| gRPC `Unavailable/DeadlineExceeded/ResourceExhausted/Aborted/Internal` | `server.Retryable(err)==true` | 退避重试(发送类靠 cmid 幂等) |
| `Unauthenticated/PermissionDenied/InvalidArgument/NotFound/...` | `Retryable==false` | 修配置或提示,不重试 |

## 测试

```sh
cd sdk/go && GOWORK=off go test ./...
```

契约测试在 root module 的 `e2e/sdk_contract_test.go`:SDK 的 caller 元数据必须被
`internal/caller` 拦截器接受,业务拒绝与传输错误必须被正确分类。
