# sdk/dart —— Dart/Flutter 绑定

`package:linkx` 通过 Dart FFI 调 `linkx-ffi` 的 C ABI,跨边界只搬
`linkx.sdk.v1.Request/Reply` 字节。

## 目录

```
lib/src/native.dart   C ABI 的 dart:ffi 映射(LinkxBuf/函数指针/加载)
lib/src/client.dart   LinkxClient(handle 生命周期、post、next/wait、replies 流)
lib/src/control.dart  控制协议手写编解码(Request/Reply/Event)
lib/src/config.dart   TLS/代理/连接配置
lib/src/export.dart   冷数据导出任务(建/查/下载)
lib/src/media.dart    媒体上传/下载封装(LinkxMedia)
lib/src/errors.dart   错误类型
test/fake_gateway.dart  独立实现的 LengthField v2 + 网关 protobuf 假网关
test/linkx_client_test.dart  假网关端到端测试
tool/real_gateway_probe.dart 真实网关联调 CLI
```

## 构建 native 库

```sh
cd sdk/rust
cargo build -p linkx-ffi          # debug;Dart 测试默认找这个
# 或 cargo build -p linkx-ffi --release
```

Dart 侧按以下顺序找库:

1. 环境变量 `LINKX_FFI_LIB`(绝对路径);
2. 从当前目录向上找 `sdk/rust/target/{debug,release}/liblinkx_ffi.{dylib,so}`;
3. 平台默认库名(`DynamicLibrary.open`);
4. iOS 使用 `DynamicLibrary.process()`(静态链接进 App)。

## 测试

```sh
cd sdk/dart
dart pub get
dart test
```

假网关测试覆盖:NeedToken -> token -> Ready -> Subscribe -> Send ->
SendAcked + Delivered + Cursor;以及非法 Request、close 幂等、reply 解码黄金字节。

## 用法

```dart
import 'package:linkx/linkx.dart';

final client = LinkxClient.connect(
  LinkxConfig(
    host: 'gw.example.com',
    port: 8443,
    device: 'pixel-8',
    tls: LinkxTlsConfig(webpkiRoots: true),
  ),
);

client.replies().listen((reply) {
  switch (reply) {
    case NeedTokenReply():
      client.postRequest(ProvideTokenRequest(token));
    case EventReply(:final event):
      if (event is StateChangedEvent && event.state == LinkxState.ready) {
        client.postRequest(const SubscribeRequest('p:1001:1002'));
      }
    default:
      break;
  }
});

client.postRequest(
  SendRequest(conv: 'p:1001:1002', cmid: 'm1', content: LinkxContent.text('hi')),
);
```

`nextReply()` 非阻塞;`waitReply(timeout)` 会阻塞调用线程;`replies()` 是
轮询流(每次非阻塞 next),适合 Flutter UI 线程。需要严格零阻塞时把
`LinkxClient` 放进独立 isolate(本层不依赖 isolate,可直接复用)。

## 真实网关

先在 `e2e/` 起 authmock/core/gateway(见 `e2e/README.md`),然后:

```sh
cd sdk/dart
# e2e 网关证书是自签 CA-as-end-entity,rustls 会拒绝;debug 下用 --insecure。
dart run tool/real_gateway_probe.dart \
  --host 127.0.0.1 --port 8080 --token tk-alice \
  --conv p:1001:1002 --insecure

# 如果是正常的 CA + leaf 证书(或私有 CA),用 --ca:
dart run tool/real_gateway_probe.dart \
  --host gw.example.com --port 8443 --token "$TOKEN" \
  --conv p:1001:1002 --ca ca.pem
```

`--insecure` 只在 debug 构建生效;生产配置必须用 `--ca` 或系统根证书。

Android USB 真机的 Flutter 级联调测试在
`sdk/flutter/linkx_demo/integration_test/`,见该目录 README。IM demo 在
`sdk/flutter/linkx_demo/lib/im_demo.dart`,同机双账号互发消息。

## Flutter

桌面/移动示例在 `sdk/flutter/linkx_demo`,依赖本包(path)。见该目录 README。
