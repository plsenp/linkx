import 'dart:async';
import 'dart:typed_data';

import 'package:linkx/linkx.dart';
import 'package:test/test.dart';

import 'fake_gateway.dart';

/// 把 reply 缓冲起来,避免 waitFor 之间丢掉"先到但暂时不匹配"的事件。
class ReplyPump {
  ReplyPump(this.client);
  final LinkxClient client;
  final List<LinkxReply> _pending = <LinkxReply>[];
  final List<String> errors = <String>[];

  Future<T> waitFor<T extends LinkxReply>(
    bool Function(T reply) predicate, {
    Duration timeout = const Duration(seconds: 5),
  }) async {
    final deadline = DateTime.now().add(timeout);
    while (DateTime.now().isBefore(deadline)) {
      for (var i = 0; i < _pending.length; i++) {
        final reply = _pending[i];
        if (reply is T && predicate(reply)) {
          _pending.removeAt(i);
          return reply;
        }
      }
      final reply = client.nextReply();
      if (reply != null) {
        if (reply is T && predicate(reply)) return reply;
        if (reply is EventReply && reply.event is ErrorEvent) {
          final e = reply.event as ErrorEvent;
          errors.add('ErrorEvent(${e.code}: ${e.msg})');
        }
        _pending.add(reply);
      } else {
        await Future<void>.delayed(const Duration(milliseconds: 2));
      }
    }
    final pendingKinds = _pending.map((r) => r.runtimeType.toString()).toList();
    throw TimeoutException(
      '等待 reply 超时; pending=$pendingKinds errors=$errors '
      'native=${client.native.lastError()}',
      timeout,
    );
  }
}

void main() {
  late LinkxNative native;

  setUpAll(() {
    native = LinkxNative.open();
    expect(native.abiVersion(), 1);
  });

  test('C ABI 版本与库版本可读', () {
    expect(native.abiVersion(), 1);
    expect(native.version(), isNotEmpty);
  });

  test('控制协议编码与 Rust 侧黄金字节一致', () {
    expect(
      ProvideTokenRequest('tok').encode(),
      Uint8List.fromList([0x12, 0x05, 0x0a, 0x03, 0x74, 0x6f, 0x6b]),
    );
    expect(
      TimerFiredRequest(id: 4, generation: 99).encode(),
      Uint8List.fromList([0x6a, 0x04, 0x08, 0x04, 0x10, 0x63]),
    );
    expect(
      LinkxContent.text('hi'),
      Uint8List.fromList([0x0a, 0x04, 0x0a, 0x02, 0x68, 0x69]),
    );

    expect(
      LinkxControl.decodeReply(Uint8List.fromList([0x32, 0x00])),
      isA<NeedTokenReply>(),
    );
    final ready = LinkxControl.decodeReply(
      Uint8List.fromList([0x3a, 0x04, 0x0a, 0x02, 0x08, 0x04]),
    );
    expect(ready, isA<EventReply>());
    expect(
      (ready as EventReply).event,
      isA<StateChangedEvent>()
          .having((e) => e.state, 'state', LinkxState.ready),
    );

    final frame = LinkxControl.decodeReply(
      Uint8List.fromList([0x0a, 0x04, 0x0a, 0x02, 0xde, 0xad]),
    );
    expect(frame, isA<FrameReply>());
    expect((frame as FrameReply).bytes, Uint8List.fromList([0xde, 0xad]));

    final ack = LinkxControl.decodeReply(Uint8List.fromList([
      0x3a,
      0x08,
      0x32,
      0x06,
      0x0a,
      0x02,
      0x6d,
      0x31,
      0x10,
      0x07,
    ]));
    expect(ack, isA<EventReply>());
    final ackEvent = (ack as EventReply).event;
    expect(ackEvent, isA<SendAckedEvent>());
    expect(
      ackEvent,
      isA<SendAckedEvent>()
          .having((e) => e.cmid, 'cmid', 'm1')
          .having((e) => e.seq, 'seq', 7)
          .having((e) => e.dup, 'dup', false),
    );

    final err = LinkxControl.decodeReply(Uint8List.fromList([
      0x3a,
      0x07,
      0x42,
      0x05,
      0x08,
      0x04,
      0x12,
      0x01,
      0x78,
    ]));
    expect(
      (err as EventReply).event,
      isA<ErrorEvent>()
          .having((e) => e.code, 'code', 4)
          .having((e) => e.msg, 'msg', 'x'),
    );

    // int32 负数按 protobuf 的 64 位补码 varint 编码;解码要还原成 -5。
    final negative = LinkxControl.decodeReply(Uint8List.fromList([
      0x3a, 0x10, // Reply.event, len 16
      0x42, 0x0e, // Event.error, len 14
      0x08, 0xfb, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
      0x01, // code=-5
      0x12, 0x01, 0x78, // msg="x"
    ]));
    expect(
      (negative as EventReply).event,
      isA<ErrorEvent>().having((e) => e.code, 'code', -5),
    );
  });

  test('假网关端到端:NeedToken -> Ready -> Send -> ACK + Push', () async {
    final gateway = await FakeGateway.start();
    final client = LinkxClient.connect(
      LinkxConfig(
        host: '127.0.0.1',
        port: gateway.port,
        device: 'dart-e2e',
      ),
      native: native,
    );
    final pump = ReplyPump(client);
    try {
      await pump.waitFor<NeedTokenReply>((_) => true);

      client.postRequest(const ProvideTokenRequest('tk-alice'));
      await pump.waitFor<EventReply>(
        (r) =>
            r.event is StateChangedEvent &&
            (r.event as StateChangedEvent).state == LinkxState.ready,
      );
      expect(gateway.lastAuthToken, 'tk-alice');
      expect(gateway.lastAuthDevice, 'dart-e2e');

      const conv = 'p:1001:1002';
      client.postRequest(const SubscribeRequest(conv));
      final sentContent = LinkxContent.text('hello');
      client.postRequest(
        SendRequest(conv: conv, cmid: 'm1', content: sentContent),
      );

      final ack = await pump.waitFor<EventReply>(
        (r) => r.event is SendAckedEvent,
      );
      final ackEvent = (ack).event as SendAckedEvent;
      expect(ackEvent.cmid, 'm1');
      expect(ackEvent.seq, 7);

      final delivered = await pump.waitFor<EventReply>(
        (r) => r.event is DeliveredEvent,
      );
      final deliveredEvent = delivered.event as DeliveredEvent;
      expect(deliveredEvent.conv, conv);
      expect(deliveredEvent.seq, 1);

      final cursor = await pump.waitFor<EventReply>(
        (r) =>
            r.event is CursorEvent &&
            (r.event as CursorEvent).lastSeq == 1 &&
            (r.event as CursorEvent).maxSeq == 1,
      );
      expect((cursor.event as CursorEvent).conv, conv);

      expect(gateway.lastSendConv, conv);
      expect(gateway.lastSendCmid, 'm1');
      expect(gateway.lastSendBody, sentContent);
      expect(deliveredEvent.sender, 1001);
      expect(deliveredEvent.ts, isPositive);
      expect(deliveredEvent.kind, '');
      expect(deliveredEvent.payload, sentContent);
      expect(LinkxContent.tryDecodeText(deliveredEvent.payload), 'hello');
      expect(pump.errors, isEmpty);
    } finally {
      client.close();
      await gateway.close();
    }
  });

  test('非法 Request 返回错误但不破坏 handle;close 幂等', () async {
    final gateway = await FakeGateway.start(pushOnSend: false);
    final client = LinkxClient.connect(
      LinkxConfig(host: '127.0.0.1', port: gateway.port, device: 'dart-errors'),
      native: native,
    );
    try {
      expect(
        () => client.post(Uint8List.fromList([0xff])),
        throwsA(
          isA<LinkxException>()
              .having((e) => e.code, 'code', LinkxErrorCode.invalidRequest)
              .having((e) => e.message, 'message', contains('post')),
        ),
      );

      // handle 仍然可用。
      client.postRequest(const ForegroundRequest());
      expect(client.isClosed, isFalse);
    } finally {
      client.close();
      client.close();
      expect(client.isClosed, isTrue);
      expect(
        () => client.postRequest(const ForegroundRequest()),
        throwsA(
          isA<LinkxException>()
              .having((e) => e.code, 'code', LinkxErrorCode.closed),
        ),
      );
      await gateway.close();
    }
  });
}
