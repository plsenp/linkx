/// 测试用最小网关:LengthField v2 + 网关 protobuf 子集。
///
/// 它不依赖 Rust/Go 的任何实现,故意独立写一份,这样 Dart 端"看到"的字节
/// 才是真实协议,而不是被同一个库解释两次。
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

const int cmdAuth = 1;
const int cmdAuthOk = 2;
const int cmdSend = 3;
const int cmdSendAck = 4;
const int cmdPing = 5;
const int cmdPong = 6;
const int cmdPush = 8;

class GatewayFrame {
  GatewayFrame(this.cmd, this.seq, this.payload);
  final int cmd;
  final int seq;
  final Uint8List payload;
}

class FakeGateway {
  FakeGateway._(this._server) {
    _server.listen(_onConnection);
  }

  final ServerSocket _server;
  Socket? _socket;
  final List<GatewayFrame> frames = <GatewayFrame>[];
  final List<int> _inbuf = <int>[];
  final Completer<void> _connected = Completer<void>();
  bool _pushOnSend = true;
  final int _forceSeq = 7;
  String? lastAuthToken;
  String? lastAuthDevice;
  int? lastSendSeq;
  String? lastSendConv;
  String? lastSendCmid;
  Uint8List? lastSendBody;

  int get port => _server.port;

  Future<void> get connected => _connected.future;

  static Future<FakeGateway> start({bool pushOnSend = true}) async {
    final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
    final gateway = FakeGateway._(server);
    gateway._pushOnSend = pushOnSend;
    return gateway;
  }

  void sendPush({
    required String conv,
    required int seq,
    required List<int> body,
    String sender = '1001',
    int? ts,
    String kind = '',
  }) {
    final payload = _pb()
      ..string(1, conv)
      ..uint(2, seq)
      ..bytes(3, body)
      ..string(4, sender)
      ..uint(5, ts ?? DateTime.now().millisecondsSinceEpoch)
      ..string(6, kind);
    _send(cmdPush, 0, payload.take());
  }

  Future<void> close() async {
    await _socket?.close();
    await _server.close();
  }

  void _onConnection(Socket socket) {
    _socket = socket;
    if (!_connected.isCompleted) _connected.complete();
    socket.listen(
      _onData,
      onError: (_) => socket.destroy(),
      onDone: () {},
      cancelOnError: false,
    );
  }

  void _onData(Uint8List data) {
    _inbuf.addAll(data);
    while (true) {
      final frame = _decodeFrame(_inbuf);
      if (frame == null) return;
      _inbuf.removeRange(0, frame.$1);
      _handleFrame(frame.$2);
    }
  }

  void _handleFrame(GatewayFrame frame) {
    frames.add(frame);
    switch (frame.cmd) {
      case cmdAuth:
        lastAuthToken = _stringField(frame.payload, 1);
        lastAuthDevice = _stringField(frame.payload, 2);
        final authOk = (_pb()..uint(1, 1001)).take();
        _send(cmdAuthOk, frame.seq, authOk);
      case cmdSend:
        lastSendConv = _stringField(frame.payload, 1);
        lastSendCmid = _stringField(frame.payload, 2);
        lastSendBody = _bytesField(frame.payload, 3);
        lastSendSeq = _forceSeq;
        final ack = (_pb()
              ..string(1, lastSendCmid ?? '')
              ..uint(2, _forceSeq))
            .take();
        _send(cmdSendAck, frame.seq, ack);
        if (_pushOnSend) {
          sendPush(
            conv: lastSendConv ?? '',
            seq: 1,
            body: lastSendBody ?? const <int>[],
            sender: '1001',
          );
        }
      case cmdPing:
        _send(cmdPong, 0, const <int>[]);
      default:
        break;
    }
  }

  void _send(int cmd, int seq, List<int> payload) {
    final socket = _socket;
    if (socket == null) return;
    final total = 1 + 1 + 4 + 1 + payload.length;
    final out = Uint8List(4 + total);
    final view = ByteData.sublistView(out);
    view.setUint32(0, total, Endian.big);
    out[4] = 2; // version
    out[5] = cmd;
    view.setUint32(6, seq, Endian.big);
    out[10] = 0; // ext len
    out.setRange(11, out.length, payload);
    socket.add(out);
  }

  /// 返回 (consumed, frame) 或 null(半帧)。
  static (int, GatewayFrame)? _decodeFrame(List<int> buf) {
    if (buf.length < 4) return null;
    final view = ByteData.sublistView(Uint8List.fromList(buf.sublist(0, 4)));
    final len = view.getUint32(0, Endian.big);
    if (len < 7) throw const FormatException('frame length < fixed header');
    final total = 4 + len;
    if (buf.length < total) return null;
    if (buf[4] != 2) throw FormatException('bad version ${buf[4]}');
    final cmd = buf[5];
    final seq = ByteData.sublistView(Uint8List.fromList(buf.sublist(6, 10)))
        .getUint32(0, Endian.big);
    final extLen = buf[10];
    final payloadStart = 11 + extLen;
    if (payloadStart > total) {
      throw const FormatException('ext len out of range');
    }
    final payload = Uint8List.fromList(buf.sublist(payloadStart, total));
    return (total, GatewayFrame(cmd, seq, payload));
  }
}

// --- 极简 protobuf 读写(只用于假网关) ---

class _PbWriter {
  final BytesBuilder _out = BytesBuilder(copy: false);

  void varint(int value) {
    var v = value;
    while (v >= 0x80) {
      _out.addByte((v & 0x7f) | 0x80);
      v >>>= 7;
    }
    _out.addByte(v);
  }

  void uint(int field, int value) {
    if (value == 0) return;
    varint(field << 3);
    varint(value);
  }

  void bytes(int field, List<int> value) {
    if (value.isEmpty) return;
    varint((field << 3) | 2);
    varint(value.length);
    _out.add(value);
  }

  void string(int field, String value) {
    if (value.isEmpty) return;
    bytes(field, utf8.encode(value));
  }

  Uint8List take() => _out.toBytes();
}

_PbWriter _pb() => _PbWriter();

String _stringField(List<int> bytes, int want) {
  final b = _bytesField(bytes, want);
  return utf8.decode(b, allowMalformed: true);
}

Uint8List _bytesField(List<int> bytes, int want) {
  var pos = 0;
  while (pos < bytes.length) {
    final key = _varint(bytes, pos);
    pos = key.$2;
    final field = key.$1 >> 3;
    final wire = key.$1 & 7;
    if (wire != 2) {
      pos = _skip(bytes, pos, wire);
      continue;
    }
    final len = _varint(bytes, pos);
    pos = len.$2;
    final value = Uint8List.fromList(bytes.sublist(pos, pos + len.$1));
    pos += len.$1;
    if (field == want) return value;
  }
  return Uint8List(0);
}

(int, int) _varint(List<int> bytes, int pos) {
  var result = 0;
  var shift = 0;
  while (true) {
    final b = bytes[pos++];
    result |= (b & 0x7f) << shift;
    if ((b & 0x80) == 0) return (result, pos);
    shift += 7;
  }
}

int _skip(List<int> bytes, int pos, int wire) {
  switch (wire) {
    case 0:
      return _varint(bytes, pos).$2;
    case 1:
      return pos + 8;
    case 2:
      final n = _varint(bytes, pos);
      return n.$2 + n.$1;
    case 5:
      return pos + 4;
    default:
      throw FormatException('wire $wire');
  }
}
