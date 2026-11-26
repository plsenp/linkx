/*
 * linkx 客户端 SDK 的 C ABI。
 *
 * 这是手写头文件,与 Rust 侧 crates/ffi/src/c_abi.rs 的导出逐条对应。
 * 跨 FFI 只搬两种 protobuf 字节:
 *   - Request:linkx.sdk.v1.Request(宿主 -> 内核);
 *   - Reply:  linkx.sdk.v1.Reply  (内核 -> 宿主)。
 * 业务模型不在这一层重复定义。
 *
 * 典型用法(Dart FFI / cgo / C):
 *   LinkxClient *c = linkx_client_new("127.0.0.1", 8080, "my-device");
 *   while (!done) {
 *       LinkxBuf r = {0};
 *       int32_t n = linkx_client_wait_reply(c, 100, &r);
 *       if (n == 1) { handle_reply(r.data, r.len); linkx_reply_free(&r); }
 *       else if (n < 0) { log(linkx_last_error()); break; }
 *   }
 *   linkx_client_free(c);
 *
 * 所有权(必须读):
 *   - LinkxClient*:由 *_new* 创建,只能由 linkx_client_free 释放一次。
 *     释放后不得再使用该指针;free 必须与其他调用互斥(最后一个调用)。
 *   - LinkxBuf: 成功取 reply(n==1)时 data 由 SDK 分配,调用方调用
 *     linkx_reply_free 释放。函数会覆盖 out 的内容,因此传入前必须是
 *     已 free 或全零的结构体。free 会清零,重复 free 安全。
 *   - 其他返回的 const char* 均为静态/线程局部字符串,调用方不得 free。
 *
 * 线程安全:
 *   - 同一个 LinkxClient 上的 linkx_client_post / next_reply / wait_reply
 *     可以被多个线程并发调用;内部会串行化 reply 队列的读取,post 不加锁。
 *   - linkx_last_error 是 thread-local:只在当前线程、下一次本库调用前有效。
 *   - 一个 Reply 只由一个线程取走;不要把同一个 LinkxBuf 交给两个线程。
 *
 * 错误处理:
 *   - 不 panic 穿过边界;任何内部 panic 都转成 LINKX_ERR_PANIC,并通过
 *     linkx_last_error 暴露说明(仅用于诊断,不保证跨版本文案稳定)。
 *   - 错误码是主版本 ABI 的一部分;新增错误码用新的负值,不复用旧值。
 */

#ifndef LINKX_H
#define LINKX_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* 主版本。linkx_client_new_with_config 的 JSON 形状与函数签名在不兼容变更时递增。 */
#define LINKX_C_ABI_VERSION 1u

/* linkx_client_post / linkx_client_free 成功。 */
#define LINKX_OK 0
/* linkx_client_next_reply / wait_reply:取到一条 reply。 */
#define LINKX_REPLY 1
/* linkx_client_next_reply / wait_reply:暂无 reply。 */
#define LINKX_NO_REPLY 0

#define LINKX_ERR_INVALID_ARGUMENT (-1)
#define LINKX_ERR_INVALID_REQUEST (-2)
#define LINKX_ERR_CLOSED (-3)
#define LINKX_ERR_PANIC (-4)
#define LINKX_ERR_INTERNAL (-5)

/* opaque handle。 */
typedef struct LinkxClient LinkxClient;

/*
 * 一条 Reply 的字节容器。
 *
 * 成功返回时 data/len/cap 由 SDK 填写;调用方读完字节后必须:
 *     linkx_reply_free(&buf);
 * 不要自己 free(data),也不要用 free()/delete 处理它。
 */
typedef struct LinkxBuf {
    uint8_t *data; /* SDK 分配;len==0 时为 NULL。 */
    size_t len;    /* 字节数。 */
    size_t cap;    /* SDK 内部容量,调用方不要修改。 */
} LinkxBuf;

/* SDK 版本字符串,例如 "0.1.0"。静态字符串,不得 free。 */
const char *linkx_version(void);

/* C ABI 主版本,应与 LINKX_C_ABI_VERSION 相等。 */
uint32_t linkx_abi_version(void);

/*
 * 当前线程最近一次失败的文字说明。没有错误时为空串。
 *
 * 返回的指针指向 thread-local 存储,只在当前线程下一次本库调用前有效;
 * 不要跨线程使用,也不要 free。
 */
const char *linkx_last_error(void);

/*
 * 创建明文直连的 client。
 *
 * host:   非空、UTF-8、以 NUL 结尾;可以是域名或 IP。
 * port:   非 0。
 * device: 非空、UTF-8、以 NUL 结尾;用于顶号判定,不承载安全语义。
 *
 * 返回 NULL 表示参数非法或内部创建失败;原因见 linkx_last_error()。
 * 明文只建议用于内网联调;公网/移动网络请用 linkx_client_new_with_config。
 */
LinkxClient *linkx_client_new(const char *host, uint16_t port, const char *device);

/*
 * 用 JSON 配置创建 client(支持 TLS 与企业 HTTP CONNECT 代理)。
 *
 * JSON 形状(所有字段名区分大小写):
 * {
 *   "host": "gw.example.com",          // 必填,非空
 *   "port": 8443,                      // 必填,非 0
 *   "device": "pixel-8",               // 可选,缺省 "linkx-sdk"
 *   "tls": {                           // 可选;缺省=明文
 *     "webpki_roots": true,            // 可选,缺省 true;false 时必须给 ca_pem
 *     "ca_pem": "-----BEGIN CERTIFICATE-----\n...", // 可选,追加私有 CA
 *     "insecure_skip_verify": false    // 可选;仅 debug 构建可用,e2e 自签用
 *   },
 *   "proxy": {                         // 可选;缺省=直连
 *     "url": "http://proxy.corp:8080", // 必填;只支持 http:// 代理
 *     "username": "alice",             // 可选;Basic 认证
 *     "password": "secret",            // 可选
 *     "no_proxy": ["localhost", ".internal"] // 可选;命中则直连
 *   },
 *   "store": {                         // 可选;缺省=不落库
 *     "path": "/data/app/linkx.db"     // SQLite 文件;目录会自动创建
 *   }
 * }
 *
 * 配了 store 后:交付的消息由 SDK 自己写进 SQLite(StoreCmd 不再转交宿主),
 * 本地查询走 Request 26/27/28(QueryMessages/LocalStats/ClearLocal)。
 * 不配则保持旧行为:StoreCmd 交给宿主,由宿主自己实现存储。
 *
 * 代理失败不会静默直连;TLS 证书错误属于不可重试错误。
 * 返回 NULL 表示 JSON/参数非法或内部创建失败;原因见 linkx_last_error()。
 */
LinkxClient *linkx_client_new_with_config(const char *config_json);

/*
 * 提交一条 linkx.sdk.v1.Request 字节。
 *
 * request 在函数返回前完成解码与复制,调用方随后可释放自己的 buffer。
 * 返回 LINKX_OK 或负错误码。非法 protobuf 返回 LINKX_ERR_INVALID_REQUEST,
 * 并且不会把半解码的请求交给状态机。
 */
int32_t linkx_client_post(const LinkxClient *client,
                          const uint8_t *request,
                          size_t request_len);

/*
 * 非阻塞取一条 Reply。
 *
 * 返回:
 *   1  (LINKX_REPLY)        out 已填好,调用方负责 linkx_reply_free。
 *   0  (LINKX_NO_REPLY)     当前没有 reply,out 被清零。
 *  <0  参数错误/client 已关闭/panic;out 被清零,原因见 linkx_last_error。
 *
 * 同一个 handle 可以被多个线程并发调用;每条 reply 只会被一个调用取走。
 */
int32_t linkx_client_next_reply(const LinkxClient *client, LinkxBuf *out);

/*
 * 最多等待 timeout_ms 毫秒取一条 Reply。timeout_ms=0 等价于 next_reply。
 *
 * 返回值语义与 next_reply 相同;0 表示超时(不是错误)。
 *
 * 注意:等待期间只会串行化其他线程的 next/wait 调用,不会阻塞 post。
 */
int32_t linkx_client_wait_reply(const LinkxClient *client,
                                uint32_t timeout_ms,
                                LinkxBuf *out);

/*
 * 释放一条 Reply,并把结构体清零。NULL、已经 free 过的结构都安全。
 * 传入的 LinkxBuf 必须来自本库的成功调用,不能手工构造(除非全零)。
 */
void linkx_reply_free(LinkxBuf *reply);

/*
 * 释放 client handle 并等待后台 driver 线程退出。
 *
 * 必须在所有 post/next/wait 调用结束之后调用,且只能调用一次。
 * NULL 安全;调用后 handle 指针立即失效。
 */
void linkx_client_free(LinkxClient *client);

#ifdef __cplusplus
} /* extern "C" */
#endif

#endif /* LINKX_H */
