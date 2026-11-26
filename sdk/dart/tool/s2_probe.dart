/// S2 的端到端探针:媒体上传/下载 + 已读回执 + @ 标记。
///
/// 用法(先起 e2e 环境,见 e2e/README.md):
///   cd sdk/dart
///   LINKX_FFI_LIB=../rust/target/debug/liblinkx_ffi.dylib \
///   dart run tool/s2_probe.dart --insecure \
///     --host 127.0.0.1 --port 8080 --media http://127.0.0.1:8200
///
/// 断言:
///   1. 上传一张 1x1 PNG → 返回 url/mime/size → 下载回来字节一致;
///   2. alice 发一条 @bob 的文本 → 两端收到,mention 解出 uid 1002;
///   3. bob 上报已读 → alice 收到 ReadReceipt(readerUid=1002);
///   4. alice 发一条图片消息(用上传得到的 url)→ 发送成功。
library;

import 'dart:async';
import 'dart:io';
import 'dart:typed_data';

import 'package:linkx/linkx.dart';

/// 1x1 透明 PNG(67 字节)。
final Uint8List onePixelPng = Uint8List.fromList([
  0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, //
  0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
  0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
  0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
  0x89, 0x00, 0x00, 0x00, 0x0a, 0x49, 0x44, 0x41,
  0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
  0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00,
  0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae,
  0x42, 0x60, 0x82,
]);

/// 一个客户端 + 自己的 pending 队列,提供按谓词等待。
class _Peer {
  _Peer(this.name, this.client);
  final String name;
  final LinkxClient client;
  final List<LinkxReply> _pending = [];
  final DateTime _deadline = DateTime.now().add(const Duration(seconds: 15));

  Future<T> waitFor<T extends LinkxReply>(
      bool Function(T) pred, String what) async {
    while (DateTime.now().isBefore(_deadline)) {
      for (var i = 0; i < _pending.length; i++) {
        final r = _pending[i];
        if (r is T && pred(r)) {
          _pending.removeAt(i);
          return r;
        }
      }
      final r = client.nextReply();
      if (r == null) {
        await Future<void>.delayed(const Duration(milliseconds: 5));
        continue;
      }
      if (r is T && pred(r)) return r;
      if (r is EventReply) {
        final event = r.event;
        // 调试:回执到底有没有到达(不匹配也打印 kind=read 的推送)。
        if (event is DeliveredEvent && event.kind == 'read') {
          stderr.writeln(
              '[$name] 收到 read 推送 conv=${event.conv} seq=${event.seq}');
        }
        if (event is ErrorEvent) {
          stderr.writeln('[$name] ErrorEvent ${event.code}: ${event.msg}');
        } else if (event is FatalEvent) {
          throw StateError('[$name] Fatal: ${event.reason}');
        } else if (event is KickedEvent) {
          throw StateError('[$name] Kicked: ${event.reason}');
        }
      }
      _pending.add(r);
    }
    throw TimeoutException('[$name] 等待 $what 超时');
  }

  void close() => client.close();
}

Future<_Peer> _login(
  String name,
  String token,
  LinkxConfig config,
) async {
  final peer = _Peer(name, LinkxClient.connect(config));
  await peer.waitFor<NeedTokenReply>((_) => true, 'NeedToken');
  peer.client.postRequest(ProvideTokenRequest(token));
  await peer.waitFor<EventReply>(
    (r) =>
        r.event is StateChangedEvent &&
        (r.event as StateChangedEvent).state == LinkxState.ready,
    'Ready',
  );
  return peer;
}

Future<void> main(List<String> argv) async {
  Root args = Root.parse(argv);
  final config = LinkxConfig(
    host: args.host,
    port: args.port,
    device: 's2-probe-alice',
    tls: args.insecure
        ? const LinkxTlsConfig(webpkiRoots: false, insecureSkipVerify: true)
        : const LinkxTlsConfig(webpkiRoots: true),
  );
  final bobConfig = LinkxConfig(
    host: args.host,
    port: args.port,
    device: 's2-probe-bob',
    tls: config.tls,
  );

  _Peer? alice;
  _Peer? bob;
  LinkxMedia? media;
  var failures = 0;
  void check(bool ok, String what) {
    if (ok) {
      stdout.writeln('  ✓ $what');
    } else {
      failures++;
      stderr.writeln('  ✗ $what');
    }
  }

  try {
    // ---- 1. 媒体上传/下载 ----
    media = LinkxMedia(baseUrl: Uri.parse(args.media), token: args.tokenAlice);
    final uploaded = await media.upload(kind: 'image', bytes: onePixelPng);
    check(uploaded.url.startsWith('/v1/media/'), '上传返回相对 url: ${uploaded.url}');
    check(uploaded.mime == 'image/png', 'mime=${uploaded.mime}');
    check(uploaded.size == onePixelPng.length, 'size=${uploaded.size}');
    final downloaded = await media.download(uploaded.url);
    check(
      downloaded.length == onePixelPng.length &&
          List.generate(
                  downloaded.length, (i) => downloaded[i] == onePixelPng[i])
              .every((x) => x),
      '下载字节与上传一致(${downloaded.length} B)',
    );

    // ---- 2. 两个客户端登录并订阅单聊 ----
    alice = await _login('alice', args.tokenAlice, config);
    bob = await _login('bob', args.tokenBob, bobConfig);
    const conv = 'p:1001:1002';
    alice.client.postRequest(const SubscribeRequest(conv));
    bob.client.postRequest(const SubscribeRequest(conv));
    stdout.writeln('  ✓ alice/bob Ready 并订阅 $conv');

    // ---- 3. @ 提醒:alice 发带 mention 的文本 ----
    final cmid = 's2-${DateTime.now().millisecondsSinceEpoch}';
    alice.client.postRequest(SendRequest(
      conv: conv,
      cmid: cmid,
      content: LinkxContent.text('@Bob 看一下', mentions: [1002]),
    ));
    final ack = await alice.waitFor<EventReply>(
      (r) =>
          r.event is SendAckedEvent && (r.event as SendAckedEvent).cmid == cmid,
      'SendAcked',
    );
    final seq = (ack.event as SendAckedEvent).seq;
    stdout.writeln('  ✓ alice 发送带 mention 的文本 seq=$seq');

    // 注意:推送不带 cmid(那是发送方自己的客户端消息 id),所以对端只能
    // 按服务端分配的 seq 匹配。
    final delivered = await bob.waitFor<EventReply>(
      (r) =>
          r.event is DeliveredEvent && (r.event as DeliveredEvent).seq == seq,
      'bob Delivered',
    );
    final content =
        LinkxContent.decode((delivered.event as DeliveredEvent).payload);
    // 注意:不能在 `content is TextContent &&` 之后调 mentions —— 类型提升后
    // 会解析成 TextContent.mentions 字段。扩展按静态类型解析,先取结果。
    final mentionedMe = content.mentions(1002);
    check(content is TextContent && mentionedMe, 'bob 解码出 @ 自己');

    // ---- 4. 已读回执:bob 标已读 → alice 收到 ----
    bob.client.postRequest(MarkReadRequest(conv: conv, seq: seq));
    await bob.waitFor<EventReply>(
      (r) => r.event is ReadAckedEvent,
      'bob ReadAcked',
    );
    final receipt = await alice.waitFor<EventReply>(
      (r) =>
          r.event is ReadReceiptEvent &&
          (r.event as ReadReceiptEvent).readerUid == 1002,
      'alice ReadReceipt',
    );
    final ev = receipt.event as ReadReceiptEvent;
    check(ev.lastSeq >= seq, 'alice 收到已读回执 lastSeq=${ev.lastSeq}');
    check(ev.ts > 0, '回执带服务端时间戳 ts=${ev.ts}');

    // ---- 5. 图片消息:用上传得到的 url ----
    final imgCmid = 's2-img-${DateTime.now().millisecondsSinceEpoch}';
    alice.client.postRequest(SendRequest(
      conv: conv,
      cmid: imgCmid,
      content: LinkxContent.image(url: uploaded.url, width: 1, height: 1),
    ));
    final imgAck = await alice.waitFor<EventReply>(
      (r) =>
          r.event is SendAckedEvent &&
          (r.event as SendAckedEvent).cmid == imgCmid,
      '图片 SendAcked',
    );
    final imgSeq = (imgAck.event as SendAckedEvent).seq;
    final imgDelivered = await bob.waitFor<EventReply>(
      (r) =>
          r.event is DeliveredEvent &&
          (r.event as DeliveredEvent).seq == imgSeq,
      'bob 图片 Delivered',
    );
    final img =
        LinkxContent.decode((imgDelivered.event as DeliveredEvent).payload);
    check(img is ImageContent && img.url == uploaded.url, 'bob 解码出图片 url');
  } catch (err, stack) {
    failures++;
    stderr.writeln('FAILED: $err\n$stack');
  } finally {
    alice?.close();
    bob?.close();
    media?.close();
  }

  if (failures > 0) {
    stderr.writeln('$failures 条断言失败');
    exitCode = 1;
  } else {
    stdout.writeln('S2 探针全部通过');
  }
}

class Root {
  Root({
    required this.host,
    required this.port,
    required this.media,
    required this.tokenAlice,
    required this.tokenBob,
    required this.insecure,
  });

  final String host;
  final int port;
  final String media;
  final String tokenAlice;
  final String tokenBob;
  final bool insecure;

  static Root parse(List<String> argv) {
    var host = '127.0.0.1';
    var port = 8080;
    var media = 'http://127.0.0.1:8200';
    var tokenAlice = 'tk-alice';
    var tokenBob = 'tk-bob';
    var insecure = false;
    for (var i = 0; i < argv.length; i++) {
      switch (argv[i]) {
        case '--host':
          host = argv[++i];
        case '--port':
          port = int.parse(argv[++i]);
        case '--media':
          media = argv[++i];
        case '--token-alice':
          tokenAlice = argv[++i];
        case '--token-bob':
          tokenBob = argv[++i];
        case '--insecure':
          insecure = true;
        default:
          stderr.writeln('未知参数: ${argv[i]}');
          exit(2);
      }
    }
    return Root(
      host: host,
      port: port,
      media: media,
      tokenAlice: tokenAlice,
      tokenBob: tokenBob,
      insecure: insecure,
    );
  }
}
