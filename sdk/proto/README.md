# sdk/proto —— SDK 控制协议(语言无关)

`linkx.sdk.v1` 是**宿主 ↔ SDK 内核**的字节协议,不是客户端 ↔ 服务端的线上协议:

- 线上协议在仓库根的 `proto/`(gateway/history/read/conv),由服务端与客户端各自编码;
- 这里定义的是 SDK 内部 FFI 边界:`post(request_bytes)` / `poll(reply_bytes)`
  两个函数收发的 protobuf 信封。

为什么单独放、且独立演进:

1. 它是 SDK 的 ABI 契约,跨 Rust core、Kotlin/Swift 绑定、wasm、Dart FFI 一致;
2. 首版由 Rust 手写编解码(core 不引入 prost)。**当前实现已超出本 schema**:
   Request 17–29、Event 12–23 已在 `sdk/rust/crates/core/src/control.rs` 落地,
   但还没回填到这里。过渡期以 `control.rs` 为准,schema 需按代码补齐;
3. 变更纪律:oneof 只能追加;字段编号不可复用;未知字段/未知 oneof 分支必须忽略。

Rust 编解码、`post/poll` 映射与黄金字节对拍**已实现**;待补的是把实现回填进
schema,让外部绑定生成器能直接用。
