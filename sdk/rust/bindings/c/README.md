# C ABI(Dart FFI / cgo / C)

`linkx.h` 是手写头文件,与 `crates/ffi/src/c_abi.rs` 的 `extern "C"` 导出逐条对应。
跨边界只搬 `linkx.sdk.v1.Request` / `Reply` 字节,不重复定义业务模型。

## 导出

| 函数 | 用途 |
|---|---|
| `linkx_client_new(host, port, device)` | 明文直连 |
| `linkx_client_new_with_config(json)` | TLS / 企业代理(见下) |
| `linkx_client_post(client, ptr, len)` | 提交 Request 字节 |
| `linkx_client_next_reply(client, out)` | 非阻塞取一条 Reply:1/0/<0 |
| `linkx_client_wait_reply(client, timeout_ms, out)` | 带超时取一条 |
| `linkx_reply_free(out)` | 释放 Reply 字节,结构清零 |
| `linkx_client_free(client)` | 释放 handle 并 join driver 线程 |
| `linkx_last_error()` | 当前线程最近错误(thread-local) |
| `linkx_version()` / `linkx_abi_version()` | 版本 / ABI 主版本 |

## 所有权

- `LinkxClient*` 由 `*_new*` 创建,只能 `linkx_client_free` 一次;free 必须是该
  handle 的最后一个调用。
- `LinkxBuf` 成功时由 SDK 分配;调用方必须 `linkx_reply_free`。`next_reply`/`wait_reply`
  会覆盖 `out` 的内容,所以传入前必须是全零或已 free 的结构。
- `linkx_reply_free` 会清零,重复 free 安全;`linkx_client_free(NULL)` 安全。
- `linkx_last_error` 的指针是 thread-local,只到当前线程下一次本库调用前有效。

## 线程模型

`post` / `next_reply` / `wait_reply` 可从多个线程并发调用同一个 handle:
- `post` 走无锁 channel;
- reply 队列在 handle 内串行化,每条 reply 只会被一个线程取走;
- `free` 不能与其他调用并发。

C ABI 的每个入口都 `catch_unwind`;release 也保留 `panic = "unwind"`(见
`sdk/rust/Cargo.toml`),因此 panic 转错误码而不是穿过 FFI。

## 构建

```sh
cd sdk/rust
cargo build -p linkx-ffi --release
# macOS:   target/release/liblinkx_ffi.dylib
# Linux:   target/release/liblinkx_ffi.so
# Windows: target/release/linkx_ffi.dll
# 另有 liblinkx_ffi.a,可静态链接进 iOS/Android App。
```

Android 交叉编译前置见 `sdk/rust/scripts/android-env.sh` 与 `sdk/rust/README.md`。
iOS 需要完整 Xcode 产出 XCFramework(本机只有 CommandLineTools 时无法验证)。

## JSON 配置

`linkx_client_new_with_config` 接受:

```json
{
  "host": "gw.example.com",
  "port": 8443,
  "device": "pixel-8",
  "tls": {
    "webpki_roots": true,
    "ca_pem": "-----BEGIN CERTIFICATE-----\n...",
    "insecure_skip_verify": false
  },
  "proxy": {
    "url": "http://proxy.corp:8080",
    "username": "alice",
    "password": "secret",
    "no_proxy": ["localhost", ".internal"]
  }
}
```

`tls` 缺省=明文,`proxy` 缺省=直连。`insecure_skip_verify` **只在 debug 构建**
可用,用于 e2e 自签网关;release 构建会拒绝该配置。

## 自检

```sh
make sdk-c-header   # 用 C11 编译 compile_check.c(检查头文件/签名)
make sdk-ffi-test   # Rust 直接声明 extern "C" 调用的冒烟 + 并发测试
```
