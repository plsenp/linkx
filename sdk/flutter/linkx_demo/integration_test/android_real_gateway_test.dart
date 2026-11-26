/// 真机(Android)对真实 linkx gateway 的端到端测试。
///
/// 运行前:
///   1. 本机起 e2e 的 authmock/core/gateway(端口 8080);
///   2. `adb reverse tcp:8080 tcp:8080`;
///   3. `flutter test integration_test/android_real_gateway_test.dart -d <device>`;
///   4. 可选 --dart-define=LINKX_TOKEN=... / LINKX_CONV=...。
///
/// 这验证的是完整链路:Flutter APK -> jniLibs 里的 liblinkx_ffi.so -> C ABI
/// -> linkx 内核 -> TLS -> 真实网关 -> 认证/发送/Push。
library;

import 'dart:async';

import 'package:flutter_test/flutter_test.dart';
import 'package:integration_test/integration_test.dart';
import 'package:linkx/linkx.dart';

const _host = String.fromEnvironment('LINKX_HOST', defaultValue: '127.0.0.1');
const _port = int.fromEnvironment('LINKX_PORT', defaultValue: 8080);
const _token = String.fromEnvironment('LINKX_TOKEN', defaultValue: 'tk-alice');
const _conv = String.fromEnvironment('LINKX_CONV', defaultValue: 'p:1001:9002');

void main() {
  IntegrationTestWidgetsFlutterBinding.ensureInitialized();

  testWidgets('Android 真机 -> 真实网关:认证/发送/Push', (tester) async {
    expect(LinkxNative.instance.abiVersion(), 1);
    final client = LinkxClient.connect(
      const LinkxConfig(
        host: _host,
        port: _port,
        device: 'android-real-gateway',
        // e2e 网关使用自签证书;这是 debug 构建,内存中的 insecure 配置
        // 由 Rust 的 debug_assertions 门禁保护。
        tls: LinkxTlsConfig(webpkiRoots: false, insecureSkipVerify: true),
      ),
    );
    final pending = <LinkxReply>[];
    final deadline = DateTime.now().add(const Duration(seconds: 20));

    Future<T> waitFor<T extends LinkxReply>(
      bool Function(T) predicate,
      String what,
    ) async {
      while (DateTime.now().isBefore(deadline)) {
        for (var i = 0; i < pending.length; i++) {
          final r = pending[i];
          if (r is T && predicate(r)) {
            pending.removeAt(i);
            return r;
          }
        }
        final r = client.nextReply();
        if (r == null) {
          await Future<void>.delayed(const Duration(milliseconds: 5));
          continue;
        }
        if (r is T && predicate(r)) return r;
        pending.add(r);
      }
      throw TimeoutException(
        '等待 $what 超时; pending=${pending.map((r) => r.runtimeType).toList()} '
        'native=${client.native.lastError()}',
        const Duration(seconds: 20),
      );
    }

    try {
      await waitFor<NeedTokenReply>((_) => true, 'NeedToken');
      client.postRequest(const ProvideTokenRequest(_token));

      await waitFor<EventReply>(
        (r) =>
            r.event is StateChangedEvent &&
            (r.event as StateChangedEvent).state == LinkxState.ready,
        'StateChanged(Ready)',
      );

      client.postRequest(const SubscribeRequest(_conv));
      final cmid = 'android-real-${DateTime.now().millisecondsSinceEpoch}';
      client.postRequest(
        SendRequest(
          conv: _conv,
          cmid: cmid,
          content: LinkxContent.text('hello from android real device'),
        ),
      );

      final ack = await waitFor<EventReply>(
        (r) =>
            r.event is SendAckedEvent &&
            (r.event as SendAckedEvent).cmid == cmid,
        'SendAcked($cmid)',
      );
      expect((ack.event as SendAckedEvent).seq, greaterThan(0));

      final delivered = await waitFor<EventReply>(
        (r) =>
            r.event is DeliveredEvent &&
            (r.event as DeliveredEvent).conv == _conv,
        'Delivered($_conv)',
      );
      expect((delivered.event as DeliveredEvent).seq, greaterThan(0));
    } finally {
      client.close();
    }
  }, timeout: const Timeout(Duration(minutes: 2)));
}
