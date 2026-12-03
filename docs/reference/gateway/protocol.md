---
id: gateway-protocol
title: 网关接入协议
type: reference
status: active
area: gateway
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: gateway-commands, gateway-errors, message-lifecycle
---

# 网关接入协议

> TL;DR:客户端与网关之间是「gwx LengthField v2 分帧 + protobuf payload」两层协议;
> 帧头 `version` 恒为 1,业务版本看 `AuthRequest.proto`;TLS 一旦配置就整条监听链路强制加密。
> 适用:所有长连接客户端与网关运维 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 外层帧负责分帧和请求关联,内层 protobuf 由 `Cmd` 决定;帧头 `seq` 只是**连接内**请求关联号,重连归零,消息身份与幂等键是 `cmid`。
- 业务协议版本由 `AuthRequest.proto` 表达,当前服务端上限为 1;帧头 `version` 不属于业务。
- 配了 `tls.cert_file` + `tls.key_file` 就只接受 TLS,不支持同端口明文回退。
- 网关不做消息排序;`seq` 由 sequencer 分配,网关只负责转发与下行。

## 细节

### 帧格式

```
|4B 总长|1B version|1B cmd|4B seq|1B extLen|ext|payload|
```

| 字段 | 说明 |
|---|---|
| 总长 | gwx LengthField v2 的长度字段 |
| `version` | gwx 帧格式版本,当前恒为 1;业务不要用它做协议版本 |
| `cmd` | `linkx.gateway.v1.Cmd` 枚举值,线上宽度 1 字节(上限 255) |
| `seq` | 连接内请求关联号;重连归零,不是消息身份 |
| `ext` | gwx 的 TLV 扩展区,当前未使用(预留给 trace id / 路由键) |
| `payload` | protobuf;message 类型由 `Cmd` 决定,不额外带类型标记 |

定义在 `proto/linkx/gateway/v1/gateway.proto`,`.pb.go` 就地生成并入库;改协议后跑
`make proto`。客户端必须**忽略不认识的 Cmd**,否则服务端每加一个命令都要强制升级客户端。
裸 TCP 与 WebSocket 共用同一套 codec:裸 TCP 直接传上述字节流,WS 把同一条字节流封装
进 message。命令与 payload 清单见 [commands.md](commands.md)。

### 协议版本

`AuthRequest.proto` 是客户端实现的协议版本,`0` 视为 `1`(老客户端不会填)。服务端上限是
编译期常量 `maxProtocolVersion`,当前为 1,不是配置项;超出直接回
`UNSUPPORTED_PROTO`。这个字段与帧头 `version` 不是一回事,后者是 gwx 的帧格式版本,
业务无权解释。

### 认证

`Authenticator` 把 `token`(和 `device`)换成 `uid`。**uid 绝不能由客户端自报**,否则
任何人都能冒充。

linkx 不签发、不续期、不吊销 token,这三件事归独立认证服务。客户端先从认证服务取
token,再带 token 连网关;网关调它换 uid,契约在 `proto/linkx/auth/v1/auth.proto`,
实现在 `authclient`。热路径上的三个机制:

| 机制 | 解决什么 |
|---|---|
| 缓存(LRU,默认 60s) | 重连风暴里同一 token 不反复回源;它同时是吊销生效延迟上限 |
| 单飞 | 同一毫秒内同一 token 的并发认证只打一次上游 |
| 并发上限(默认 256) | 无效 token 的随机刷会全部穿透缓存,没有它就是把认证服务交出去 |

吊销延迟:缓存过期(≤60s)后回源,拿到 `UNAUTHENTICATED` 会立刻删缓存并拒绝;认证
服务不可用时有 stale 窗口(默认 = `cache_ttl`),已认证用户仍可重连。最坏吊销延迟
= `cache_ttl` + `stale_ttl`;只有「上游没给出答案」才兜底,检查过并拒绝不兜底。

`StaticTokens` 只用于开发联调:token 明文在配置里、不能吊销、没有过期。
`auth_service.addr` 与 `tokens` 互斥,同时配或都不配都是启动错误。

认证成功后调 `c.Bind(uid, device)`:`(uid, device)` 相同的旧连接被顶号(先 `KICK`
再排空关闭)、登记到 Registry、触发 `OnAuthed`;reaper 的 `AuthTimeout` 兜住一直不
认证的连接。默认 `auth_timeout` 10s、`cache_ttl` / `stale_ttl` 各 60s、`max_inflight` 256。

### TLS

配了 `tls.cert_file` + `tls.key_file` 就启用,**整条监听链路强制 TLS**:监听器被
`tls.NewListener` 包装,解密后的字节流才交给 mux 做帧 / WS 分流。

| 客户端用 | 结果 |
|---|---|
| `tls://gw:8080` + LengthField 帧 | 可以 |
| `wss://gw:8080` | 可以 |
| `ws://gw:8080` | 握手阶段失败 |
| `tcp://gw:8080` 明文帧 | 服务端读 TLS 记录头就关闭,客户端拿到 EOF |

**不做「同端口同时收明文与 TLS」**:mux 能按首字节分流,但配错的客户端会静默降级成
明文 token,服务端日志还没有异常;要灰度就另起实例。代价是健康检查、内网探针也必须
走 TLS。明文被拒不是 `CMD_ERROR`:TLS 握手早于帧解析,客户端看到 `EOF` 或
`connection reset`。

配置键:`cert_file` / `key_file`(必须同时给,只给一个是启动错误)、`min_version`
(只接受 `"1.2"` 默认与 `"1.3"`)、`handshake_timeout`(默认 10s,与 mux 的
`SniffTimeout` 5s 叠加取先到)。证书启动时加载一次,轮换靠滚动重启;`profile=prod`
时缺 TLS 直接拒绝启动,开发环境明文监听打 WARN。

装配位置在 `std`,不在 `mux`:两处都配会让每个连接被 TLS 包两次,表现为握手永远
超时。`std` 还处理了 TLS 连接的写合并(`tls.Conn` 不支持 writev)。

### 超时与错误语义

`Send` 返回错误时按「确定没写 / 可能已写」分两类:

- `FailedPrecondition` / `InvalidArgument`:确定没进 raw,回 `RETRY` 并**保持连接**,
  退避后原样重发安全。
- 其余下游错误:记录可能已进 raw,回 `TIMEOUT` 并返回 error 让 gwx 关闭连接;继续
  处理后续帧会让确认顺序与实际 seq 错位。重连后用**同一个 cmid** 重发,靠去重拿回原 seq。

**撤回是例外:失败不回 error、不断连接。** 同 cmid 重发会命中去重,不影响后续确认顺序。
默认时限:`send_timeout` 5s、`history_timeout` 5s、`auth_timeout` 10s;错误码见
[errors.md](errors.md)。

### 在线状态(presence)

认证成功时把 `(uid, sid) → gateway_addr` 写进 Redis hash `online:<uid>`,连接关闭时删除;
这是 pusher 做路由的唯一依据。

```
online:<uid>                       hash
  <sid>  →  <gateway 地址>         一条连接一个 field,各自有 TTL
```

- field 是会话 ID 不是设备号;value 只有网关地址,设备过滤在网关本地做。默认
  `presence_ttl` 90s / `presence_refresh` 30s;正常关闭走 `HDEL`,TTL 只兜 `kill -9`。
- 续期用 `HEXPIRE`,同时修掉「有 field 但没有 TTL」的条目;返回 `-2` 时连值一起补写。
- `Register` 失败**不让认证失败**(presence 是推送路由,不是访问控制);注销放在
  `OnClose`,不用 `OnDeauthed`(后者身份撤销后连接可能还在收帧)。
- Redis < 7.4 启动失败;`NewClient` 失败默认降级为「本实例不参与在线状态」,
  `redis.require_on_start=true` 才拒绝启动。`redis.addr` 为空则不启用;配了就必须给
  可达的 `gateway_addr`,端口等于 `grpc_listen`。

### 下行推送接口

`GatewayPushService` 是进程内对 pusher 的 gRPC 接口(`push.proto`),由独立端口
`grpc_listen`(默认 `:9091`)服务,不与长连接端口复用。

```
PushRequest{msg: Push, uids: []int64, device: string}
  → PushResponse{delivered, failed, offline}
```

实现只有一条关键路径:按 uid 查 `Registry.Sessions`,把命中的连接收齐,调**一次**
`gwx.Broadcast`(按 codec 分组,整组只编码一次)。

- **按 uid 不按 sid**:presence 的 sid 是注册快照,Registry 是实时视图(device 为空才推所有端)。
- **批量**:一条群消息几百个收件人,响应只给三个计数,不给逐 uid 结果。
- **单条连接写失败不升级成 RPC 错误**:推送尽力而为,可靠投递靠 `(conv, seq)` 落库 +
  重连拉历史;`failed` 只是观测,`offline` 是 presence 脏数据信号。
- 关停时先 `GracefulStop` 推送端口,再排空长连接,免得推送被记成 `offline`。

### 连接配额与帧预算

- 没有**消息速率**限流;连接数配额有:未认证全局 / 每 IP(`MaxUnauth`,默认 10000 /
  `MaxUnauthPerIP`,默认 200),已认证全局 / 每 uid / 每 IP(`MaxAuthed`、
  `MaxAuthedPerUID` 默认 8、`MaxAuthedPerIP`;0 = 不限),超限计入 `gateway_authed_rejected_total`。
- 单帧 payload 上限 `MaxPayload` 默认 64KB,历史应答会按它二次截断。
- `CMD_PONG` / `CMD_ERROR` / `CMD_KICK` 走高优先级写队列,不被业务消息积压拖住。

## 验证

```bash
go test ./internal/gateway/          # 内存引擎:认证/顶号/超时/协议版本/统计
go test ./internal/gateway/ -run TLS # 真 socket:TLS 裸帧、明文拒绝、wss 认证
make proto                           # 改 .proto 后重生成并提交
```

e2e 网关**一律启用 TLS**(`e2e/gencert.sh`),完整环境见 [端到端验证](../../runbooks/e2e.md)。

## 相关

- [网关命令与 payload](commands.md)
- [网关错误码与重试语义](errors.md)
- [一条消息的一生](../../overview/message-lifecycle.md)
- [部署形态与端口](../runtime/deployment.md)
