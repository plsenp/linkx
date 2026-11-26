/// 真机 UI 级联调:启动 Flutter demo,填表 -> 点连接 -> 点发送,
/// 通过真实网关完成认证/发送/Push。
///
/// 前置与 SDK 级测试相同:
///   1. 本机起 e2e authmock/core/gateway;
///   2. `adb reverse tcp:8080 tcp:8080`;
///   3. `flutter test integration_test/android_ui_real_gateway_test.dart -d <device>`。
library;

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:integration_test/integration_test.dart';
import 'package:linkx_demo/main.dart';

const _conv = String.fromEnvironment('LINKX_CONV', defaultValue: 'p:1001:9001');

void main() {
  IntegrationTestWidgetsFlutterBinding.ensureInitialized();

  testWidgets('Android UI -> 真实网关:连接/认证/发送/Push', (tester) async {
    await tester.pumpWidget(const LinkxDemoApp());
    await tester.pumpAndSettle();

    Future<void> enter(Key key, String text) async {
      final finder = find.byKey(key);
      await tester.ensureVisible(finder);
      await tester.enterText(finder, text);
      await tester.pump();
    }

    Future<void> waitForLog(String needle,
        {Duration timeout = const Duration(seconds: 25)}) async {
      final deadline = DateTime.now().add(timeout);
      while (DateTime.now().isBefore(deadline)) {
        await Future<void>.delayed(const Duration(milliseconds: 100));
        await tester.pump();
        if (find.textContaining(needle).evaluate().isNotEmpty) return;
      }
      // 失败时把整块日志打出来,方便定位是 TLS、认证还是网络问题。
      final logs = find.byType(SelectableText);
      final text = logs.evaluate().isEmpty
          ? '<no logs>'
          : tester.widget<SelectableText>(logs.first).data;
      throw TestFailure('等待日志 "$needle" 超时。当前日志:\n$text');
    }

    await enter(const Key('host-field'), '127.0.0.1');
    await enter(const Key('port-field'), '8080');
    await enter(const Key('token-field'), 'tk-alice');
    await enter(const Key('conv-field'), _conv);
    await tester.tap(find.byKey(const Key('insecure-checkbox')));
    await tester.pump();
    await tester.ensureVisible(find.byKey(const Key('connect-button')));
    await tester.tap(find.byKey(const Key('connect-button')));
    await tester.pump();

    await waitForLog('State -> ready');

    await enter(const Key('message-field'), 'hello from android UI');
    await tester.ensureVisible(find.byKey(const Key('send-button')));
    await tester.tap(find.byKey(const Key('send-button')));
    await tester.pump();

    await waitForLog('SendAcked');
    await waitForLog('Delivered');
  }, timeout: const Timeout(Duration(minutes: 3)));
}
