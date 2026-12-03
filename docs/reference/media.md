---
id: media
title: 媒体服务
type: reference
status: active
area: media
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: gateway-protocol
---

# 媒体服务

> TL;DR:`cmd/media` 负责 `Content.Image/File/Audio/Video` 的 `url`;独立进程、
> 无状态、对象存储承载数据。PUT 按 magic bytes 判型,GET 支持单段 Range。
> 适用:客户端/接入方 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- 媒体服务是独立进程,**无状态、无数据库**:状态全部在对象存储里,扩容就是多起实例。
- 路由只有两条:`PUT /v1/media/{kind}` 与 `GET /v1/media/{key}`,
  两者都要求 `Authorization: Bearer <客户端 token>`,与网关长连接同一个 token。
- 上传类型由服务端按 **magic bytes** 判定,客户端自报的 `Content-Type` 不参与;
  `file` 放行任意内容(ext=bin)。
- 下载由服务端代理,支持**单段 Range**(206 / 416 / `Accept-Ranges: bytes`);
  多段 Range 回退为 200 整段。
- 媒体下载**只校验 token,不校验会话成员资格**,这是显式契约,不是漏做。
- 配置的 prefix 必须与归档错开,否则媒体对象会被 GC 当成归档清理。

## 细节与证据

### 协议

```
PUT  /v1/media/{kind}      kind ∈ image|file|audio|video
GET  /v1/media/{key}       key 形如 <uid>/<32位hex>.<ext>
```

**PUT**

- body 是文件内容,必须带 `Content-Length`;chunked 返回 411。
- 类型由服务端按 magic bytes 判定;`image` / `audio` / `video` 判不出已知魔数
  → 415;`file` 放行任意内容。
- ext 与下载时的 `Content-Type` 来自同一张判型表,客户端"名字撒谎"不构成攻击面。
- 成功返回:
  `{"url":"/v1/media/<key>","size":n,"sha256":"...","mime":"..."}`。
- `url` 是**相对路径**:客户端拼自己的域名,消息内容里不出现部署拓扑(与冷读导出的
  `download_path` 同一约定)。

**GET**

- 服务端代理下载,不下发签名 URL:对象存储在内网客户端够不着、presign 签出去撤不回、
  endpoint 是部署细节。
- `Content-Type` 由 key 的 ext 反推(上传时判的,对象内容不会变)。
- 支持单段 Range:`Range: bytes=...` 返回 `206` 与 `Content-Range`,越界 `416`,
  响应带 `Accept-Ranges: bytes`(视频拖动)。多段 Range 回退为 `200` 整段
  (客户端几乎不用)。

### 鉴权模型

| | 冷读导出下载 | 媒体下载 |
|---|---|---|
| 校验 | token + **会话成员资格**(下载时重查) | 仅 token |
| 对象归属 | 整个会话的历史导出 | 单条消息的内容 |

下载不校验会话成员是显式契约:媒体在上传时还没有归属(消息没发出去),转发后同一个
url 会出现在多个会话里,「按 conv 校验」在这个模型下不成立。可见性靠两条:token
必须有效,以及 url 不可猜测(32 位 hex 随机)。谁拿到 url,谁就是从某条消息里拿到的。
e2e 有一条用例(carol 非成员下载成功)固定这个契约——将来有人想"顺手加上成员校验"
会先把它弄红,转发场景必须先另行设计。

### 限制(默认值)

| 项 | 默认 | 说明 |
|---|---|---|
| `max_bytes` | 20MB | 超限立刻 413,不收 body |
| `timeout` | 60s | 单请求时限;弱网调配置不改代码 |
| `max_inflight_per_uid` | 4 | 单用户并发上限,上传/下载都计入 |

### 配置

见 `cmd/media/config.example.json`。要点:

- `auth_service`:与网关同形、同一个认证服务;
- `object_store`:与 core/ingress 同形。**prefix 必须与归档的错开**
  (GC 按前缀扫描,共前缀等于媒体被当成归档清理掉)。

### 客户端封装

Dart 侧 `LinkxMedia` 提供上传、下载与 URL 解析;挂载前缀跟随服务端
`media.prefix`(默认 `/v1/media`,可直接配 `prefix:` 覆盖)。上传要求长度已知
(与服务端 `Content-Length` 契约一致),下载有 `maxBytes` 兜底。认证与长连接共用
token,下载走系统 HTTP、不占长连接。

## 怎么验证

```sh
go test ./media/...          # httptest 走真 handler,memBlob 注入故障/延迟
cd sdk/dart && dart test     # LinkxMedia 单测(本地 HttpServer 替身)
```

`media/media_test.go` 覆盖鉴权、伪装判型、`file` 放行未知、ftyp brand 区分
mp4/m4a、大小上限、chunked 拒收、key 形状与路径穿越、per-uid 并发上限、跨 uid
下载。反向验证:让 `kindAllows` 短路恒真,伪装用例必须红;去掉大小预检,413 用例
应变 500。

e2e 主套件 `runMedia()`:上传 → 发消息 → 推送 → 下载字节一致,以及
401/415/413/404 四条拒绝路径。Dart `tool/s2_probe.dart` 对真实网关 + media 验证
上传 1x1 PNG → 下载字节一致、图片消息 url 可解。

## 相关

- 网关协议与帧格式:[`gateway/protocol.md`](gateway/protocol.md)
- 消息内容定义(Image/File/Audio/Video):[`proto.md`](proto.md)
