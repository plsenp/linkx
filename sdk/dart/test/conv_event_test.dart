import 'dart:convert';

import 'package:linkx/linkx.dart';
import 'package:test/test.dart';

List<int> encodeConvEvent({
  required int type,
  required String convId,
  required int actorUid,
  required int targetUid,
  int atMs = 0,
  int untilMs = 0,
  String reason = '',
  int role = 0,
}) {
  final out = <int>[];
  void varint(int value) {
    while (value > 0x7f) {
      out.add((value & 0x7f) | 0x80);
      value >>= 7;
    }
    out.add(value);
  }

  void fieldVarint(int field, int value) {
    varint((field << 3) | 0);
    varint(value);
  }

  void fieldBytes(int field, List<int> bytes) {
    varint((field << 3) | 2);
    varint(bytes.length);
    out.addAll(bytes);
  }

  fieldVarint(1, type);
  fieldBytes(2, utf8.encode(convId));
  fieldVarint(3, actorUid);
  fieldVarint(4, targetUid);
  fieldVarint(5, atMs);
  if (untilMs > 0) fieldVarint(6, untilMs);
  if (reason.isNotEmpty) fieldBytes(7, utf8.encode(reason));
  if (role > 0) fieldVarint(8, role);
  return out;
}

void main() {
  test('ConvEvent 解码:被拉进群', () {
    final ev = decodeConvEvent(encodeConvEvent(
      type: 2, // MEMBER_JOINED
      convId: 'g:1',
      actorUid: 2001,
      targetUid: 10000003,
      atMs: 1760000000000,
      reason: '加入群聊',
    ));
    expect(ev.type, LinkxConvEventType.memberJoined);
    expect(ev.convId, 'g:1');
    expect(ev.actorUid, 2001);
    expect(ev.targetUid, 10000003);
    expect(ev.atMs, 1760000000000);
    expect(ev.reason, '加入群聊');
  });

  test('ConvEvent 解码:各类型', () {
    for (final (raw, want) in [
      (1, LinkxConvEventType.dissolved),
      (3, LinkxConvEventType.memberLeft),
      (4, LinkxConvEventType.memberKicked),
      (5, LinkxConvEventType.memberMuted),
      (8, LinkxConvEventType.ownerTransferred),
    ]) {
      final ev = decodeConvEvent(
          encodeConvEvent(type: raw, convId: 'g:1', actorUid: 1, targetUid: 2));
      expect(ev.type, want, reason: 'type=$raw');
    }
  });

  test('ConvEvent 解码:未知类型归 unspecified', () {
    final ev = decodeConvEvent(
        encodeConvEvent(type: 99, convId: 'g:1', actorUid: 1, targetUid: 2));
    expect(ev.type, LinkxConvEventType.unspecified);
  });
}
