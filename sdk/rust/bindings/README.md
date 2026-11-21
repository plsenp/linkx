# UniFFI 绑定产物

由 `scripts/gen-bindings.sh` 生成,源是 `crates/ffi` 的 `LinkxClient`:

- `kotlin/`: `LinkxClient(host, port, device)` + `post(bytes)` + `poll(): List<ByteArray>`;
- `swift/`: 同名 API + `linkx_ffiFFI.h`(C 头,Swift 通过 modulemap 引用)。

生成绑定不需要 NDK/Xcode(只要 host cdylib);**编译/打包** Kotlin AAR、Swift
XCFramework 才需要 Android NDK 与完整 Xcode,本机缺失(见 docs/sdk.md §11.3)。

业务模型不在这层重复定义:Request/Reply 是 protobuf 字节协议,绑定只搬字节。

## Android NDK(本机)

NDK r27c 已装在工作区 `.toolchain/android-ndk`(不入库)。交叉编译:

```sh
source sdk/rust/scripts/android-env.sh
rustup target add aarch64-linux-android   # 需要写 RUSTUP_HOME
cargo build -p linkx-ffi --target aarch64-linux-android --release
```

尚未完成:`rustup target` 的安装(本机 `~/.rustup` 不可写,需用户在自己的终端执行);
AAR 打包(Gradle)。

## Xcode(本机)

**未安装**:完整 Xcode 只能通过 App Store / Apple Developer 账号下载(约 10GB+,
需要 Apple ID 登录),无法在无人交互的环境里完成。iOS 侧建议用 macOS CI
(GitHub Actions `macos-*` runner 自带 Xcode)产出 XCFramework。

## 决策变更(2026-11-22):移动端先用 Flutter

- 移动端一期 = Flutter,绑定走 **Dart FFI → C ABI**(`linkx-ffi` 的
  `extern "C"` 接口),不再等 Kotlin/Swift 原生壳;
- 现有 UniFFI Kotlin/Swift 生成物保留,原生壳立项时再打包 AAR/XCFramework;
- C ABI 约定(下一步实现):
  - `linkx_client_new(host, port, device) -> *mut`
  - `linkx_client_post(handle, ptr, len) -> i32`
  - `linkx_client_next_reply(handle, out) -> i32`(1=有,0=暂无,<0=错误)
  - `linkx_reply_free(reply)`、`linkx_client_free(handle)`
  - 所有字节所有权在跨边界时明确:SDK 分配、调用方用配套 free 释放。
