# media — 媒体上传/下载服务

`Content` 里 `Image`/`File`/`Audio`/`Video` 的 `url` 字段由本服务签发。
独立进程,无状态、无数据库 —— 状态全部在对象存储里,扩容就是多起几个实例。

## 协议

```
PUT  /v1/media/{kind}      kind ∈ image|file|audio|video
GET  /v1/media/{key}       key 形如 <uid>/<32位hex>.<ext>
```

两者都要求 `Authorization: Bearer <客户端 token>` —— 与网关长连接用的是
**同一个 token**(同一个认证服务),客户端不需要第二套凭证。

### PUT

- body 是文件内容,必须带 `Content-Length`(chunked 返回 411);
- 类型由服务端按 **magic bytes** 判定,客户端自报的 Content-Type 不参与
  判型 —— ext 和下载时的 Content-Type 都来自同一张表,「名字撒谎」这个
  攻击面不存在;
- `image`/`audio`/`video` 判不出已知魔数 → 415;`file` 放行任意内容
  (ext=bin),任意文件本来就是 File 消息的定义;
- 成功返回 `{"url":"/v1/media/<key>","size":n,"sha256":"...","mime":"..."}`。

`url` 是**相对路径**:客户端拼自己的域名,消息内容里永远不出现部署拓扑
(与冷读导出的 `download_path` 同一约定)。

### GET

- 服务端代理下载(与冷读下载同一立场,见 `history/download.go` 头部注释:
  对象存储在内网客户端够不着、presign 签出去撤不回、endpoint 是部署细节);
- `Content-Type` 由 key 的 ext 反推(上传时判的,对象内容不会变);
- **支持单段 Range**:`Range: bytes=...` 返回 `206` 与 `Content-Range`,
  越界返回 `416`,响应带 `Accept-Ranges: bytes`(视频拖动)。多段 Range
  回退为 `200` 整段(客户端几乎不用);仍走服务端代理,不下发签名 URL。

## 鉴权模型(与冷读下载的关键差异)

| | 冷读导出下载 | 媒体下载 |
|---|---|---|
| 校验 | token + **会话成员资格**(下载时重查) | 仅 token |
| 对象归属 | 整个会话的历史导出 | 单条消息的内容 |

下载不校验会话成员是**显式契约**,不是漏了:媒体在上传时还没有归属
(消息没发出去),转发后同一个 url 出现在多个会话里,「按 conv 校验」
在这个模型下根本不成立。可见性靠两条:token 必须有效,以及 url 不可
猜测(32 位 hex 随机)。谁拿到了 url,谁就是从某条消息里拿到的。
e2e 里有一条用例(carol 非成员下载成功)固定这个契约 —— 将来有人想
「顺手加上成员校验」会先把它弄红,转发场景那时必须先另行设计。

## 限制

| 项 | 默认 | 说明 |
|---|---|---|
| `max_bytes` | 20MB | 超限立刻 413,不收 body |
| `timeout` | 60s | 单请求时限;弱网调配置不改代码 |
| `max_inflight_per_uid` | 4 | 单用户并发上限,上传/下载都计入 |

## 配置

见 `cmd/media/config.example.json`。要点:

- `auth_service`:与网关的同形、同一个认证服务;
- `object_store`:与 core/ingress 同形。**prefix 必须与归档的错开**
  (GC 按前缀扫描,共前缀等于媒体被当成归档清理掉)。

## 测试

- `media/media_test.go`:httptest 走真 handler,memBlob 注入故障与延迟。
  覆盖鉴权、伪装判型、file 类放行未知、ftyp brand 区分 mp4/m4a、
  大小上限、chunked 拒收、key 形状与路径穿越、per-uid 并发上限、
  跨 uid 下载(固定转发契约);
- 反向验证:`kindAllows` 短路恒真 → 伪装用例红;去掉大小预检 → 413 用例
  变 500(等 MaxBytesReader 截断后 size 校验才失败,几百 MB 已进来);
- e2e 主套件 `runMedia()`:上传 → 发消息 → 推送 → 下载字节一致,
  以及 401/415/413/404 四条拒绝路径。
