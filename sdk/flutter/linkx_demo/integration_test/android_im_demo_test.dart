/// 真机 IM demo 端到端:
///   Alice/Bob 两个 LinkxClient 同时连接真实 e2e 网关,Alice 发消息,
///   Bob 的会话页收到同一条 Push。
///
/// 前置:本机 authmock/core/gateway 已起;`adb reverse tcp:8080 tcp:8080`。
library;

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:integration_test/integration_test.dart';
import 'package:linkx_demo/im_demo.dart';

void main() {
  IntegrationTestWidgetsFlutterBinding.ensureInitialized();

  testWidgets('Android IM demo:Alice -> Bob 真机收发', (tester) async {
    await tester.pumpWidget(
      const LinkxImApp(
        autoConnect: false,
        initialSettings: ImSettings(insecure: true),
      ),
    );
    await tester.pumpAndSettle();

    Future<void> waitForText(String needle,
        {Duration timeout = const Duration(seconds: 25)}) async {
      final deadline = DateTime.now().add(timeout);
      while (DateTime.now().isBefore(deadline)) {
        await Future<void>.delayed(const Duration(milliseconds: 100));
        await tester.pump();
        if (find.textContaining(needle).evaluate().isNotEmpty) return;
      }
      throw TestFailure('等待 "$needle" 超时');
    }

    await tester.tap(find.byKey(const Key('im-connect')));
    await tester.pump();

    // Alice 与 Bob 都进入 Ready(会话页只显示当前 tab,先等 Alice 再切 Bob)。
    await waitForText('Alice(uid=1001) · Ready');
    await tester.tap(find.byKey(const Key('tab-bob')));
    await tester.pumpAndSettle();
    await waitForText('Bob(uid=1002) · Ready');

    await tester.tap(find.byKey(const Key('tab-alice')));
    await tester.pumpAndSettle();
    await tester.enterText(
        find.byKey(const Key('alice-input')), 'hello Bob, this is IM demo');
    await tester.tap(find.byKey(const Key('alice-send')));
    await tester.pump();

    // Alice 自己的回显。
    await waitForText('hello Bob, this is IM demo');

    // Bob 侧应收到同一条消息。
    await tester.tap(find.byKey(const Key('tab-bob')));
    await tester.pumpAndSettle();
    await waitForText('hello Bob, this is IM demo');
  }, timeout: const Timeout(Duration(minutes: 3)));
}
