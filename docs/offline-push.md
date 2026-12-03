# 离线触达契约(linkx → 推送网关)

> 状态:**契约已实现**。pusher 在收件人离线时发布 `OfflineEvent`;推送网关
> 是消费方,不在本仓库内。

linkx 不接任何厂商推送 SDK。当一条消息的收件人不在线时,pusher 把一条
轻量事件发到 NATS,由**推送网关**决定是否、以及如何走 APNs / FCM / 厂商
通道。本文是这两者之间的契约。

## 链路

```
客户端发消息
  → ingress/Kafka
  → pusher 算收件人 + 查 presence
      ├─ 在线:推给网关(Push RPC),原有链路
      └─ 离线:发布 OfflineEvent 到 NATS(subject=linkx.push.offline)
                → 推送网关消费 → APNs/FCM/厂商通道
```

## 消息

`linkx.offline.v1.OfflineEvent`(见 `proto/linkx/offline/v1/offline.proto`):

| 字段 | 说明 |
|---|---|
| `uid` | 收件人(离线的那个人),事件按人发 |
| `conv` | 会话 id。推送网关按它合并 |
| `seq` | 消息在会话里的序号,越大越新 |
| `kind` | 消息类型;linkx 只对用户消息发(空串),所以恒为空 |
| `preview` | 会话列表摘要,**不含正文全文**(文本 40 字/类型占位) |
| `count` | linkx 恒为 1。合并窗口累计条数由推送网关维护 |
| `ts` | 消息时间(Unix 毫秒) |
| `mention` | 这条消息是否 @ 了收件人。推送网关据此绕过免打扰 |
| `sender` | 发送者 uid,供显示"谁发的" |

## 语义与边界

- **fire-and-forget**:NATS 不是 JetStream,事件丢了不补。消息本身在会话流
  里,客户端上线后拉得到;推送只是提醒,不是投递通道。
- **只对 `kind=""` 的用户消息发**:`conv_event`(退群/入群)、`revoke`(撤回)、
  `read`(已读回执)、`card_update`(卡片状态)都不产生通知。撤回更不该把
  "你有一条消息"推给用户。
- **部分离线也触发**:群聊里在线的人走原链路,离线的人发事件 —— 两者不互斥。
- **presence 查询失败时不算离线**:`routes()` 返回错误时整批按失败重试
  (受 pusher `retry_budget` 约束),不会把「不知道是否在线」当成离线。
  只有 presence 成功返回、但 uid 不在任何网关结果里,才发离线事件。
  代价是 Redis 持续不可用时离线提醒会延迟;消息仍在会话流里。
- **批内合并**:同一批(同会话连续到达)只发最新一条用户消息的事件,避免
  100 条消息刷 100 个事件。跨批/跨会话的合并是推送网关的职责。
- **不重试**:发布失败只记日志(`linkx_pusher_offline_events_total` 统计
  **尝试**发送的事件数,不是成功数)。

## 推送网关的责任

- 厂商 token 的注册/失效处理;
- 合并窗口与去重(用 `conv` + `seq` 判新旧);
- 静默时段、免打扰(除 `mention=true`);
- 多端/多设备的去重(同一 `uid` 可能收到多条,按 `conv` 合并);
- 展示文案:用 `preview` 或按自己的隐私策略替换。

## 部署

pusher(core 内嵌或独立进程)需要 `nats_url`(已有:回执订阅也用这条连接)。
未配置 NATS 时 pusher 起不来 —— 这是既有约束,离线触达复用它,没有新增
必填配置。
