# UniFFI 绑定产物

由 `scripts/gen-bindings.sh` 生成,源是 `crates/ffi` 的 `LinkxClient`:

- `kotlin/`: `LinkxClient(host, port, device)` + `post(bytes)` + `poll(): List<ByteArray>`;
- `swift/`: 同名 API + `linkx_ffiFFI.h`(C 头,Swift 通过 modulemap 引用)。

生成绑定不需要 NDK/Xcode(只要 host cdylib);**编译/打包** Kotlin AAR、Swift
XCFramework 才需要 Android NDK 与完整 Xcode,本机缺失(见 docs/sdk.md §11.3)。

业务模型不在这层重复定义:Request/Reply 是 protobuf 字节协议,绑定只搬字节。
