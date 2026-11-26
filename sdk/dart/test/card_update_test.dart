import 'dart:typed_data';

import 'package:linkx/linkx.dart';
import 'package:test/test.dart';

/// 手写一条 CardUpdate 的 protobuf(只用来验证解码)。
List<int> encodeCardUpdate({
  required int targetSeq,
  required String cardId,
  required int revision,
  required int state,
  Uint8List? payload,
  int updatedBy = 0,
  int updatedAtMs = 0,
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

  fieldVarint(1, targetSeq);
  fieldBytes(2, cardId.codeUnits);
  fieldVarint(3, revision);
  fieldVarint(4, state);
  if (payload != null) fieldBytes(5, payload);
  fieldVarint(6, updatedBy);
  fieldVarint(7, updatedAtMs);
  return out;
}

void main() {
  test('CardUpdate 解码:全字段', () {
    final update = decodeCardUpdate(encodeCardUpdate(
      targetSeq: 42,
      cardId: 'task-1',
      revision: 1760000000000,
      state: 2, // APPROVED
      payload: Uint8List.fromList([1, 2, 3]),
      updatedBy: 10000003,
      updatedAtMs: 1760000000123,
    ));
    expect(update.targetSeq, 42);
    expect(update.cardId, 'task-1');
    expect(update.revision, 1760000000000);
    expect(update.state, LinkxCardState.approved);
    expect(update.payload, [1, 2, 3]);
    expect(update.updatedBy, 10000003);
    expect(update.updatedAtMs, 1760000000123);
  });

  test('CardUpdate 解码:未知 state 归到 unspecified', () {
    final update = decodeCardUpdate(encodeCardUpdate(
      targetSeq: 1,
      cardId: 'c',
      revision: 1,
      state: 99,
    ));
    expect(update.state, LinkxCardState.unspecified);
  });

  test('CardUpdate 解码:各状态值', () {
    for (final (raw, want) in [
      (1, LinkxCardState.pending),
      (2, LinkxCardState.approved),
      (3, LinkxCardState.rejected),
      (4, LinkxCardState.claimedByOther),
      (5, LinkxCardState.invalidated),
    ]) {
      final update = decodeCardUpdate(
          encodeCardUpdate(targetSeq: 1, cardId: 'c', revision: 1, state: raw));
      expect(update.state, want, reason: 'state=$raw');
    }
  });
}
