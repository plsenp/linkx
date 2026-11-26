# linkx Flutter IM Demo

一个最小可用的 IM 示例:同一台设备上同时登录 Alice(1001)与 Bob(1002),
两人各自持有独立的 `LinkxClient`(Dart FFI -> C ABI),通过真实 linkx gateway
互相发消息。

- 主界面:`lib/im_demo.dart`(Alice/Bob 双 Tab、消息气泡、发送框、连接状态)
- 调试页:`lib/debug_demo.dart`(AppBar 右上角虫子按钮打开,单账号收发/事件日志)
- 原生库:`android/app/src/main/jniLibs/arm64-v8a/liblinkx_ffi.so`(脚本生成,不入库)

## 当前环境能验到哪一步

- ✅ `flutter analyze` / `flutter test`(widget 渲染)
- ✅ `dart test` + 本地假网关端到端(`sdk/dart`)
- ✅ Dart CLI 对真实 gateway 联调(`sdk/dart/tool/real_gateway_probe.dart`)
- ✅ `macos/`、`android/`、`ios/` 平台 runner 已生成
- ✅ **Android USB 真机**:`integration_test/` 三条测试(SDK/调试 UI/IM 双人)
  都对真实 e2e 网关跑通(Android 17 / arm64)
- ✅ **Android release APK**:`flutter build apk --release` 通过(50.6MB,
  含 3.4MB arm64 `.so`)
- ⚠️ 本机没有完整 Xcode,`flutter run -d macos` / iOS 真机未执行。

不要为了让示例跑起来而把 Rust 的 `target/debug` 库提交进仓库。

## 1. 平台 runner

`macos/`、`android/`、`ios/` 已生成并入库。如果以后删除或需要升级模板:

```sh
cd sdk/flutter/linkx_demo
flutter create . --platforms=macos,android,ios
```

它不会改动 `lib/` 与 `test/`。

## 2. 构建 native 库

```sh
cd sdk/rust
cargo build -p linkx-ffi --release
```

## 3. 让 App 找到库

### Android 真机(已验证)

```sh
# 1) 起本机 e2e 网关(见 e2e/README.md),然后:
adb reverse tcp:8080 tcp:8080

# 2) 构建 debug 版 .so(integration test 的 insecure 自签证书路径
#    要求 Rust 的 debug_assertions 开启)
cd sdk/flutter/linkx_demo
./tool/build_android_native.sh --debug

# 3) 跑两条真机测试(一条 SDK 级、一条 UI 级)
flutter test integration_test -d <android-device-id>
```

`./tool/build_android_native.sh` 会按 NDK 交叉编译并自动复制到
`android/app/src/main/jniLibs/arm64-v8a/`(该目录已被 gitignore)。

真实验证记录:Rust `aarch64-linux-android` + NDK 28.2 交叉编译;
`flutter test integration_test -d 6ae7692d` 三条全绿(SDK / 调试 UI / IM 双人);
实机手动也验证了 Alice/Bob 双 Tab 互发与历史补拉修复;测试链路为
APK → `liblinkx_ffi.so` → C ABI → TLS → 真实 gateway → AUTH/Send/Push/History。

### macOS(开发)

在仓库内运行时,`LinkxNative` 会从当前目录向上找
`sdk/rust/target/{debug,release}/liblinkx_ffi.dylib`,所以直接:

```sh
cd sdk/flutter/linkx_demo
flutter pub get
flutter run -d macos
```

如果库在别处,指定绝对路径:

```sh
LINKX_FFI_LIB=/abs/path/liblinkx_ffi.dylib flutter run -d macos
```

正式打包时把 dylib 放进 `macos/Frameworks/` 并在 Xcode 的
"Embed & Sign" 里加入;或用 `install_name_tool` 调整 rpath。

### Android(打包)

真机调试用 `./tool/build_android_native.sh --debug`;生产构建用:

```sh
./tool/build_android_native.sh          # release,约 3.4MB/arm64
```

它会把 `liblinkx_ffi.so` 放进:

```
android/app/src/main/jniLibs/arm64-v8a/liblinkx_ffi.so
```

当前仓库工作区里放的是 **debug 版**(约 11MB),方便直接 `flutter run` 连 e2e
自签网关;打 release APK 前先跑一次不带 `--debug` 的脚本(产物约 3.4MB)。

已验证:`flutter build apk --release` 产出 50.6MB APK(arm64 `.so` 3.4MB)。

`LinkxNative` 在 Android 上用 `DynamicLibrary.open('liblinkx_ffi.so')`。
生产 release 构建的 `insecure_skip_verify` 会被 Rust 拒绝(debug_assertions
关闭),必须配置正常 CA/leaf 证书。

### iOS

把 `liblinkx_ffi.a` 链进 Runner target;`LinkxNative` 在 iOS 上用
`DynamicLibrary.process()`。需要完整 Xcode 产出 XCFramework(本机未验证)。

## 4. 联调真实网关

IM demo 默认同时登录:

| 账号 | token | uid | conv |
|---|---|---|---|
| Alice | `tk-alice` | 1001 | `p:1001:1002` |
| Bob | `tk-bob` | 1002 | `p:1001:1002` |

点 AppBar 的连接按钮;进入 Ready 后两个 Tab 都能收发。设置页可改 host/port/
CA PEM/debug 跳过校验。token 由认证服务换取;演示固定用 authmock 的两个 token。

- 公网/测试环境:TLS 留空用系统根证书;私有 CA 把 PEM 路径填进「CA PEM 路径」。
- e2e 网关的自签证书是 CA-as-end-entity,rustls 会拒绝;勾选
  「跳过 TLS 校验(仅 debug)」,且必须是 debug 构建。
- 连接成功后日志会依次出现 `NeedToken -> ProvideToken`、`State -> ready`、
  `SendAcked`、`Delivered`。

## 5. 测试

```sh
flutter test
```
