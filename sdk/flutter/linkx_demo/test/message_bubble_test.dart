// 消息气泡的渲染回归:文本/卡片/图片/文件/未知类型。
//
// 不依赖真实连接:气泡是纯 UI,给什么内容画什么。

import 'dart:typed_data';

import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:linkx/linkx.dart';
import 'package:linkx_demo/im_demo.dart';

Widget _wrap(Widget child) => MaterialApp(home: Scaffold(body: child));

ChatMessage _msg({
  required String text,
  LinkxContentData? content,
  int sender = 1002,
  bool mine = false,
}) =>
    ChatMessage(
      seq: 1,
      sender: sender,
      ts: 0,
      text: text,
      content: content,
      mine: mine,
    );

void main() {
  testWidgets('文本消息渲染正文与发送者', (tester) async {
    await tester.pumpWidget(_wrap(MessageBubble(
      message: _msg(text: 'hello', content: const TextContent('hello')),
    )));
    expect(find.text('hello'), findsOneWidget);
    expect(find.text('Bob'), findsOneWidget);
  });

  testWidgets('卡片消息渲染标题、描述与动作按钮', (tester) async {
    const card = LinkxCard(
      title: '待审批 · 请假申请',
      desc: '张三提交的「请假申请」待你审批',
      url: 'https://oa.example.com/approval/instance/i1',
      actions: [
        LinkxCardAction(
          text: '去处理',
          url: 'https://oa.example.com/approval/instance/i1',
        ),
      ],
    );
    await tester.pumpWidget(_wrap(MessageBubble(
      message: _msg(
        text: '[卡片] 待审批 · 请假申请',
        content: const CardContent(card),
      ),
    )));

    expect(find.text('待审批 · 请假申请'), findsOneWidget);
    expect(find.text('张三提交的「请假申请」待你审批'), findsOneWidget);
    expect(find.text('去处理'), findsOneWidget);

    // 点击动作按钮:链接复制到剪贴板并提示(demo 不引 url_launcher)。
    await tester.tap(find.byKey(const Key('card-action-去处理')));
    await tester.pumpAndSettle();
    expect(find.textContaining('链接已复制'), findsOneWidget);
    expect(
      find.textContaining('https://oa.example.com/approval/instance/i1'),
      findsOneWidget,
    );
  });

  testWidgets('图片消息渲染占位', (tester) async {
    await tester.pumpWidget(_wrap(MessageBubble(
      message: _msg(
        text: '[图片]',
        content: const ImageContent(url: 'https://cdn.example.com/a.png'),
      ),
    )));
    expect(find.textContaining('[图片]'), findsOneWidget);
  });

  testWidgets('文件消息渲染文件名', (tester) async {
    await tester.pumpWidget(_wrap(MessageBubble(
      message: _msg(
        text: '[文件] 报告.pdf',
        content: const FileContent(
          url: 'https://cdn.example.com/a.pdf',
          name: '报告.pdf',
        ),
      ),
    )));
    expect(find.textContaining('报告.pdf'), findsOneWidget);
  });

  testWidgets('未知类型显示不支持占位,不崩溃', (tester) async {
    await tester.pumpWidget(_wrap(MessageBubble(
      message: _msg(
        text: '[当前版本不支持]',
        content: UnknownContent(99, Uint8List(0)),
      ),
    )));
    expect(find.textContaining('当前版本不支持'), findsOneWidget);
  });

  testWidgets('content 缺失时回落到 text', (tester) async {
    await tester.pumpWidget(_wrap(MessageBubble(
      message: _msg(text: '只有摘要,没有结构化内容'),
    )));
    expect(find.text('只有摘要,没有结构化内容'), findsOneWidget);
  });
}
