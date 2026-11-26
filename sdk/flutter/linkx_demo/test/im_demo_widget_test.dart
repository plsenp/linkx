import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:linkx_demo/im_demo.dart';

void main() {
  testWidgets('IM demo 渲染 Alice/Bob 双人聊天界面', (tester) async {
    await tester.pumpWidget(const LinkxImApp(autoConnect: false));
    await tester.pumpAndSettle();

    expect(find.text('linkx IM Demo'), findsOneWidget);
    expect(find.text('Alice'), findsWidgets);
    expect(find.byKey(const Key('alice-input')), findsOneWidget);
    expect(find.byKey(const Key('alice-send')), findsOneWidget);

    await tester.tap(find.byKey(const Key('tab-bob')));
    await tester.pumpAndSettle();
    expect(find.text('Bob'), findsWidgets);
    expect(find.byKey(const Key('bob-input')), findsOneWidget);
  });
}
