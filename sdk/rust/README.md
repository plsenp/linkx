# sdk/rust —— linkx 客户端内核(Rust)

一份 Sans-I/O 内核,编译到全部客户端目标:Android/iOS(UniFFI)、Flutter 桌面
(C ABI)、Web(wasm-bindgen)。设计见 [`docs/sdk.md`](../../docs/sdk.md)。

**P0 当前只包含**:`linkx-core` 的 LengthField v2 分帧(与网关逐字节对拍)、
workspace 骨架、可移植性守门、体积/交叉编译 spike。

## 目录

```
crates/core/         纯逻辑:分帧(后续 L2/L3 状态机也在这一层)
crates/conformance/  契约用例 runner 占位(P2 实现)
spikes/sqlite-size/  P0 体积实验:rusqlite(bundled)的 native 体积/构建代价
spikes/baseline-size/ 对照基线(无依赖可执行)
spikes/wasm-size/    P0 体积实验:core 编 wasm32 + wasm-bindgen 导出
scripts/portability.sh  core 可移植性守门(wasm32 + 依赖/符号禁令)
```

## 本地校验

```sh
cd sdk/rust
cargo test                       # 含"黄金帧 vs Go 字节"对拍
./scripts/portability.sh         # 要求已装 wasm32-unknown-unknown target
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
