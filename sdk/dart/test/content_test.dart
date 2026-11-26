import 'dart:typed_data';

import 'package:linkx/linkx.dart';
import 'package:test/test.dart';

List<int> _varint(int v) {
  final out = <int>[];
  var cur = v;
  while (cur >= 0x80) {
    out.add((cur & 0x7f) | 0x80);
    cur >>>= 7;
  }
  out.add(cur);
  return out;
}

/// 手工拼一条 Reply.event 字节(与 Rust 侧 control.rs 的编号一致)。
///
/// 结构是 Reply{ event: Event },Event 里再是 `field = etag` 的子消息。
/// 注意 field>=16 时 tag 是两字节 varint,不能按单字节写。
Uint8List replyEvent(int eventField, List<int> eventInner) {
  final ev = <int>[
    ..._varint((eventField << 3) | 2),
    ..._varint(eventInner.length),
    ...eventInner,
  ];
  return Uint8List.fromList([
    ..._varint((7 << 3) | 2),
    ..._varint(ev.length),
    ...ev,
  ]);
}

void main() {
  group('LinkxContent', () {
    test('text roundtrip', () {
      final bytes = LinkxContent.text('你好');
      final decoded = LinkxContent.decode(bytes);
      expect(decoded, isA<TextContent>());
      expect((decoded as TextContent).text, '你好');
    });

    test('text with mentions roundtrip', () {
      final bytes = LinkxContent.text('@all 开会', mentions: [1001, 1002]);
      final decoded = LinkxContent.decode(bytes) as TextContent;
      expect(decoded.mentions, [1001, 1002]);
    });

    test('image roundtrip', () {
      final bytes = LinkxContent.image(
        url: 'https://cdn/a.png',
        thumbUrl: 'https://cdn/a-thumb.png',
        width: 800,
        height: 600,
        size: 12345,
      );
      final decoded = LinkxContent.decode(bytes) as ImageContent;
      expect(decoded.url, 'https://cdn/a.png');
      expect(decoded.thumbUrl, 'https://cdn/a-thumb.png');
      expect(decoded.width, 800);
      expect(decoded.height, 600);
      expect(decoded.size, 12345);
    });

    test('file roundtrip', () {
      final bytes = LinkxContent.file(
        url: 'https://cdn/report.pdf',
        name: '报告.pdf',
        mime: 'application/pdf',
        size: 999,
      );
      final decoded = LinkxContent.decode(bytes) as FileContent;
      expect(decoded.url, 'https://cdn/report.pdf');
      expect(decoded.name, '报告.pdf');
      expect(decoded.mime, 'application/pdf');
      expect(decoded.size, 999);
    });

    test('card roundtrip', () {
      final bytes = LinkxContent.card(const LinkxCard(
        title: '待审批 · 报销',
        desc: '张三 · ¥1280',
        url: 'https://oa/tasks?task=1',
        actions: [LinkxCardAction(text: '去处理', url: 'https://oa/tasks?task=1')],
      ));
      final decoded = LinkxContent.decode(bytes) as CardContent;
      expect(decoded.card.title, '待审批 · 报销');
      expect(decoded.card.actions, hasLength(1));
      expect(decoded.card.actions.first.text, '去处理');
      expect(decoded.card.url, 'https://oa/tasks?task=1');
    });

    test('unknown content type is reported, not thrown', () {
      // Content.location = 6,当前客户端没有实现解码。
      final bytes = Uint8List.fromList([(6 << 3) | 2, 2, 0x0a, 0x00]);
      final decoded = LinkxContent.decode(bytes);
      expect(decoded, isA<UnknownContent>());
      expect((decoded as UnknownContent).field, 6);
    });

    test('tryDecodeText stays compatible', () {
      expect(LinkxContent.tryDecodeText(LinkxContent.text('hi')), 'hi');
      expect(LinkxContent.tryDecodeText(LinkxContent.image(url: 'x')), isNull);
    });
  });

  group('主动查询结果的事件解码', () {
    test('ReadAcked', () {
      // read_acked: conv="c1", last_seq=5
      final inner = <int>[
        0x0a, 2, 0x63, 0x31, // conv="c1"
        0x10, 5, // last_seq=5
      ];
      final reply = LinkxControl.decodeReply(replyEvent(13, inner));
      final event = (reply as EventReply).event as ReadAckedEvent;
      expect(event.conv, 'c1');
      expect(event.lastSeq, 5);
    });

    test('DialogsPage', () {
      // dialog: conv="g:1", last_seq=9, last_read=4, unread=5, name="项目组"
      final dialog = <int>[
        0x0a, 3, 0x67, 0x3a, 0x31, // conv
        0x10, 9, // last_seq
        0x18, 4, // last_read_seq
        0x20, 5, // unread
        0x2a, 9, // name 是 3 字节 UTF-8:"项目组"
        0xe9, 0xa1, 0xb9, 0xe7, 0x9b, 0xae, 0xe7, 0xbb, 0x84,
      ];
      final inner = <int>[
        0x0a, dialog.length, ...dialog,
      ];
      final reply = LinkxControl.decodeReply(replyEvent(15, inner));
      final event = (reply as EventReply).event as DialogsPageEvent;
      expect(event.dialogs, hasLength(1));
      expect(event.dialogs.first.conv, 'g:1');
      expect(event.dialogs.first.unread, 5);
      expect(event.dialogs.first.name, '项目组');
    });

    test('ProfilesPage', () {
      // profile: uid=7, name="张三"
      final profile = <int>[
        0x08, 7, // uid
        0x12, 6, 0xe5, 0xbc, 0xa0, 0xe4, 0xb8, 0x89, // name
      ];
      final inner = <int>[
        0x08, 3, // req_id=3
        0x12, profile.length, ...profile,
      ];
      final reply = LinkxControl.decodeReply(replyEvent(20, inner));
      final event = (reply as EventReply).event as ProfilesPageEvent;
      expect(event.reqId, 3);
      expect(event.profiles.single.uid, 7);
      expect(event.profiles.single.name, '张三');
    });

    test('unknown event is preserved', () {
      final reply = LinkxControl.decodeReply(replyEvent(99, [0x0a, 1, 0x2a]));
      expect((reply as EventReply).event, isA<UnknownEvent>());
    });
  });
}
