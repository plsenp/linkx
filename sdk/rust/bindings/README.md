# 绑定产物

`crates/ffi` 现在同时导出两套绑定:

| 绑定 | 消费者 | 状态 |
|---|---|---|
| **C ABI**(手写 `c/linkx.h`) | Dart/Flutter、cgo、任意 C | **已实现**,见 `c/README.md` |
| UniFFI(Kotlin/Swift) | 未来原生 Android/iOS 壳 | 生成物保留,原生壳立项时再打包 AAR/XCFramework |

C ABI 是移动端一期(Dart FFI)的正式路径;UniFFI 的 `LinkxClient`/`TlsOptions`
等 Rust 类型仍在,但不再新增字段(避免必须重新生成 Kotlin/Swift 产物)。

## UniFFI 生成物

由 `scripts/gen-bindings.sh` 生成,源是 `crates/ffi` 的 `LinkxClient`:

- `kotlin/`: `LinkxClient(host, port, device)` + `post(bytes)` + `poll(): List<ByteArray>`;
- `swift/`: 同名 API + `linkx_ffiFFI.h`(C 头,Swift 通过 modulemap 引用)。

业务模型不在这层重复定义:Request/Reply 是 protobuf 字节协议,绑定只搬字节。

## Android NDK(本机)

本机使用 **NDK 28.2**(`/opt/homebrew/share/android-commandlinetools/ndk/28.2`);
`android-env.sh` 的默认路径是 `.toolchain/android-ndk`,不存在时按实际安装路径
覆盖。交叉编译:

```sh
source sdk/rust/scripts/android-env.sh
rustup target add aarch64-linux-android   # 需要写 RUSTUP_HOME
cargo build -p linkx-ffi --target aarch64-linux-android --release
```

本机已装 `aarch64-linux-android` target 并用 NDK 28.2 产出
`liblinkx_ffi.so`(release 约 3.4MB);Flutter 真机测试见
`sdk/flutter/linkx_demo/integration_test/`。仍待完成:AAR 打包(Gradle)。

## Xcode(本机)

**未安装**:完整 Xcode 只能通过 App Store / Apple Developer 账号下载(约 10GB+,
需要 Apple ID 登录),无法在无人交互的环境里完成。iOS 侧建议用 macOS CI
(GitHub Actions `macos-*` runner 自带 Xcode)产出 XCFramework。

## Dart/Flutter

Dart 包在 `sdk/dart`,Flutter 示例在 `sdk/flutter/linkx_demo`;两者都依赖本目录
的 C ABI。构建与测试命令见 `sdk/dart/README.md`。
