# sdk/rust —— linkx 客户端内核(Rust)

一份 Sans-I/O 内核,编译到全部客户端目标:Android/iOS/Flutter(Dart FFI → C ABI)、
未来原生壳(UniFFI)、Web(wasm-bindgen)。设计见 [`docs/sdk.md`](../../docs/sdk.md)。

当前包含:`linkx-core`(分帧 + 会话/同步状态机 + 控制协议)、`linkx-native`(tokio
I/O、rustls、CONNECT 代理)、`linkx-ffi`(手写 C ABI + UniFFI)、契约 runner 与
体积/交叉编译 spike。C ABI 约定见 [`bindings/c/README.md`](bindings/c/README.md)。

## 目录

```
crates/core/         纯逻辑:分帧、Session/Sync、控制协议
crates/native/       I/O 壳:tokio + rustls + CONNECT 代理 + driver
crates/ffi/          C ABI(Dart FFI/cgo)+ UniFFI(Kotlin/Swift)
crates/conformance/  契约用例 runner
bindings/c/linkx.h   手写 C 头文件(所有权/线程模型/错误码)
bindings/c/compile_check.c  C11 编译检查
spikes/*/            体积实验(独立 manifest,不进 workspace)
scripts/portability.sh  core 可移植性守门(wasm32 + 依赖/符号禁令)
```

## 本地校验

```sh
cd sdk/rust
cargo test                       # core/native/ffi 全部测试
cargo test -p linkx-ffi          # C ABI 冒烟 + 并发测试
./scripts/portability.sh         # 要求已装 wasm32-unknown-unknown target

# 在仓库根目录
make sdk-c-header                # C11 编译检查 linkx.h
make sdk-dart-test               # Dart 假网关端到端
make sdk-flutter-test            # Flutter widget 测试
```

## 可移植性硬约束

`linkx-core` 里出现下列任何东西,CI 必须拒绝(理由见 docs/sdk.md §2):

- `std::net` / `std::fs` / `std::thread` / `Instant::now` / `SystemTime::now` / `thread_rng`;
- 依赖 `tokio` / `rustls` / `rusqlite` / `tungstenite` / `wasm-bindgen` 等平台 crate;
- 不能编到 `wasm32-unknown-unknown`。

I/O、存储、时钟、随机数都由平台壳注入;core 只推演状态。

## 离线与工具链(重要)

- 本仓库的构建环境可能没有外网:crates 需要 `cargo vendor` 后提交/随镜像分发,
  并在 `.cargo/config.toml` 里把 `crates-io` 指到 `vendor/`(P2 前完成);
- CI 固定 Rust 版本(`rustup default 1.97.1`),`rust-toolchain.toml` 只声明
  stable + 组件/目标,避免不同机器漂移;
- 交叉编译前置:**Android 需要 NDK**(`cargo-ndk`,arm64-v8a),**iOS 需要完整
  Xcode + iOS SDK**(当前开发机只有 CommandLineTools,无法产出 XCFramework)。

## P0 spike 结果

| 目标 | 数字 |
|---|---|
| wasm(core + wasm-bindgen 导出) | 50KB raw / 20KB gzip(不含 protobuf 生成与 JS 胶水) |
| rusqlite(bundled)可执行 | 1.1MB(基线 279KB,净增 885KB) |
| rusqlite 首次 release 构建 | 7m03s(含下载;C 编译) |

复现:

```sh
cd spikes/wasm-size && cargo build --release --target wasm32-unknown-unknown && ls -l target/wasm32-unknown-unknown/release/*.wasm
cd spikes/sqlite-size && cargo build --release && ls -l target/release/spike
cd spikes/baseline-size && cargo build --release && ls -l target/release/spike   # 对照基线
```

完整记录见 [`docs/sdk.md`](../../docs/sdk.md) §11「P0 落地记录」。
