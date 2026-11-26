import 'dart:convert';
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

    test('card 的业务扩展字段往返(schema/payload/card_id/动作)', () {
      final actionPayload = Uint8List.fromList([1, 2, 3]);
      final payload = Uint8List.fromList(utf8.encode('{"task_id":"t-1"}'));
      final bytes = LinkxContent.card(LinkxCard(
        title: '待审批 · 请假',
        desc: '张三提交',
        schema: 'oa.approval.v1',
        payload: payload,
        cardId: 'card-1',
        actions: [
          LinkxCardAction(
            text: '同意',
            action: 'approve',
            payload: actionPayload,
          ),
          const LinkxCardAction(text: '拒绝', action: 'reject'),
          const LinkxCardAction(text: '详情', url: 'https://oa/tasks/1'),
        ],
      ));
      final decoded = LinkxContent.decode(bytes) as CardContent;
      expect(decoded.card.schema, 'oa.approval.v1');
      expect(decoded.card.cardId, 'card-1');
      expect(decoded.card.payload, payload);
      expect(decoded.card.actions, hasLength(3));
      expect(decoded.card.actions[0].action, 'approve');
      expect(decoded.card.actions[0].payload, actionPayload);
      expect(decoded.card.actions[1].action, 'reject');
      expect(decoded.card.actions[1].payload, isNull);
      expect(decoded.card.actions[2].action, isEmpty);
    });

    test('纯展示卡片的业务扩展字段为空(schema/payload/card_id 缺省)', () {
      final bytes =
          LinkxContent.card(const LinkxCard(title: '公告', desc: '今天下午放假'));
      final decoded = LinkxContent.decode(bytes) as CardContent;
      expect(decoded.card.schema, isEmpty);
      expect(decoded.card.payload, isNull);
      expect(decoded.card.cardId, isEmpty);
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
        0x0a,
        dialog.length,
        ...dialog,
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

  _localStoreTests();
  _s2Tests();
}

// ===========================================================================
// 本地消息库(2026-11-26 追加)
// ===========================================================================

void _localStoreTests() {
  group('本地库请求编码', () {
    test('QueryMessages 字段编号与 Rust 侧一致', () {
      final bytes = const QueryMessagesRequest(
        conv: 'c1',
        limit: 50,
        reqId: 7,
      ).encode();
      // Request 26 的 tag = (26<<3)|2 = 210 = varint d2 01;
      // inner: conv(1)="c1" | limit(9)=50 | req_id(10)=7
      expect(bytes, [
        0xd2, 0x01, 0x08, // request tag + len(8)
        0x0a, 0x02, 0x63, 0x31, // conv="c1"
        0x48, 0x32, // limit=50
        0x50, 0x07, // req_id=7
      ]);
    });

    test('LocalStats / ClearLocal 可编码', () {
      expect(const LocalStatsRequest(reqId: 3).encode(), isNotEmpty);
      expect(
        const ClearLocalRequest(scope: 2, conv: 'c1', reqId: 4).encode(),
        isNotEmpty,
      );
    });
  });

  group('本地库事件解码', () {
    test('MessageQueryPage', () {
      // record: conv="c1", seq=1, ts=100, sender=42, body="hi"
      final record = <int>[
        0x0a, 2, 0x63, 0x31, // conv
        0x10, 1, // seq
        0x18, 100, // ts
        0x20, 42, // sender
        0x3a, 2, 0x68, 0x69, // body="hi"
      ];
      final inner = <int>[
        0x08, 9, // req_id=9
        0x12, record.length, ...record, // records[0]
        0x18, 1, // has_more=true
        0x20, 5, // next_before_seq=5
        0x28, 9, // next_before_ts=9
      ];
      final reply = LinkxControl.decodeReply(replyEvent(21, inner));
      final event = (reply as EventReply).event as MessageQueryPageEvent;
      expect(event.reqId, 9);
      expect(event.records, hasLength(1));
      expect(event.records.first.conv, 'c1');
      expect(event.records.first.seq, 1);
      expect(event.hasMore, true);
      expect(event.nextBeforeSeq, 5);
    });

    test('LocalStatsResult / ClearedResult', () {
      final stats = LinkxControl.decodeReply(replyEvent(22, <int>[
        0x08, 1, // req_id
        0x10, 10, // msg_count
        0x18, 2, // conv_count
        0x20, 0, // pending_count
      ]));
      final s = (stats as EventReply).event as LocalStatsResultEvent;
      expect(s.msgCount, 10);
      expect(s.convCount, 2);

      final cleared = LinkxControl.decodeReply(replyEvent(23, <int>[
        0x08, 2, // req_id
        0x10, 3, // deleted
      ]));
      final c = (cleared as EventReply).event as ClearedResultEvent;
      expect(c.deleted, 3);
    });
  });
}

// ===========================================================================
// S2:已读回执与 @ 提醒(2026-11-26 追加)
// ===========================================================================

void _s2Tests() {
  group('@ 提醒', () {
    test('文本消息按 uid 判定 mention', () {
      final content =
          LinkxContent.decode(LinkxContent.text('@张三 审批一下', mentions: [1002]));
      expect(content.mentions(1002), true);
      expect(content.mentions(1001), false);
    });

    test('非文本消息没有 mention', () {
      final content = LinkxContent.decode(LinkxContent.image(url: 'x'));
      expect(content.mentions(1002), false);
    });

    test('空 mention 列表不误报', () {
      final content = LinkxContent.decode(LinkxContent.text('hello'));
      expect(content.mentions(1002), false);
    });
  });

  group('已读回执事件', () {
    test('ReadReceipt 解析 conv/readerUid/lastSeq/ts', () {
      const ts = 1700000000000;
      final inner = <int>[
        0x0a, 5, 0x70, 0x3a, 0x31, 0x3a, 0x32, // conv = "p:1:2"
        0x10, 2, // reader_uid = 2
        0x18, 9, // last_seq = 9
        0x20, ..._varint(ts), // ts
      ];
      final reply = LinkxControl.decodeReply(replyEvent(18, inner));
      final event = (reply as EventReply).event as ReadReceiptEvent;
      expect(event.conv, 'p:1:2');
      expect(event.readerUid, 2);
      expect(event.lastSeq, 9);
      expect(event.ts, ts);
    });
  });
}
