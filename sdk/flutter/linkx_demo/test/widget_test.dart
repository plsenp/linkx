import 'package:flutter_test/flutter_test.dart';
import 'package:linkx_demo/main.dart';

void main() {
  testWidgets('渲染接入表单与日志面板', (tester) async {
    await tester.pumpWidget(const LinkxDemoApp());
    expect(find.text('linkx Flutter Demo'), findsOneWidget);
    expect(find.text('连接'), findsOneWidget);
    expect(find.text('发送'), findsOneWidget);
    expect(find.text('事件日志'), findsOneWidget);
  });
}
