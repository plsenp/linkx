/// 面向业务/Flutter 的 `LinkxClient`。
///
/// 低层 native 调用是同步的;`nextReply` / `nextRawReply` 非阻塞,
/// `waitReply` 最多阻塞调用线程 `timeout`。Flutter UI 线程建议用 [replies]
/// 轮询流;需要严格零阻塞时,把 client 放到独立 isolate(后续 isolate pump
/// 会复用这一层,不需要改 C ABI)。
library;

import 'dart:async';
import 'dart:ffi';
import 'dart:typed_data';

import 'package:ffi/ffi.dart';

import 'config.dart';
import 'control.dart';
import 'errors.dart';
import 'native.dart';

class LinkxClient implements Finalizable {
  LinkxClient._(this._native, this._config, this._handle) {
    _native.clientFinalizer.attach(this, _handle, detach: this);
  }

  /// 用 [LinkxConfig] 创建并立即开始连接(后台 driver 线程会发起 socket)。
  factory LinkxClient.connect(LinkxConfig config, {LinkxNative? native}) {
    final lib = native ?? LinkxNative.instance;
    final handle = config.needsJsonConfig
        ? lib.createClientWithJson(config.toJson())
        : lib.createClient(config.host, config.port, config.device);
    return LinkxClient._(lib, config, handle);
  }

  /// 明文直连的便捷入口。
  factory LinkxClient.open({
    required String host,
    required int port,
    String device = 'linkx-dart',
    LinkxTlsConfig? tls,
    LinkxProxyConfig? proxy,
    LinkxNative? native,
  }) {
    return LinkxClient.connect(
      LinkxConfig(
          host: host, port: port, device: device, tls: tls, proxy: proxy),
      native: native,
    );
  }

  final LinkxNative _native;
  final LinkxConfig _config;
  Pointer<Void> _handle;
  bool _closed = false;

  LinkxConfig get config => _config;
  LinkxNative get native => _native;
  bool get isClosed => _closed;
  int get abiVersion => _native.abiVersion();
  String get version => _native.version();

  /// 提交一条 `linkx.sdk.v1.Request` 字节。失败抛 [LinkxException]。
  void post(Uint8List request) {
    _ensureOpen();
    if (request.isEmpty) {
      throw LinkxException(LinkxErrorCode.invalidArgument, 'request 不能为空');
    }
    final ptr = calloc<Uint8>(request.length);
    try {
      ptr.asTypedList(request.length).setAll(0, request);
      _native.post(_handle, ptr, request.length);
    } finally {
      calloc.free(ptr);
    }
  }

  /// 便捷方法:编码控制协议请求后提交。
  void postRequest(LinkxRequest request) => post(request.encode());

  /// 非阻塞取一条 Reply 字节;没有则返回 null。
  Uint8List? nextRawReply() => _readReply(0);

  /// 最多等待 [timeout] 取一条 Reply 字节;超时返回 null。
  Uint8List? waitRawReply(Duration timeout) {
    final ms = timeout.inMilliseconds;
    return _readReply(ms < 0 ? 0 : (ms > 0xffffffff ? 0xffffffff : ms));
  }

  /// 非阻塞取一条已解码的 Reply。
  LinkxReply? nextReply() {
    final raw = nextRawReply();
    return raw == null ? null : LinkxControl.decodeReply(raw);
  }

  /// 最多等待 [timeout] 取一条已解码的 Reply。
  LinkxReply? waitReply(Duration timeout) {
    final raw = waitRawReply(timeout);
    return raw == null ? null : LinkxControl.decodeReply(raw);
  }

  /// 把 reply 轮询包装成单订阅流。每次 tick 会尽量排空当前可用的 reply。
  ///
  /// 这是给 Flutter UI 用的低门槛接口;它仍然在调用 isolate 上同步执行 FFI,
  /// 但每次只是非阻塞 next,不会阻塞事件循环。
  Stream<LinkxReply> replies(
      {Duration interval = const Duration(milliseconds: 5)}) {
    late final StreamController<LinkxReply> controller;
    Timer? timer;
    var cancelled = false;

    void tick() {
      if (cancelled) return;
      try {
        while (!_closed) {
          final raw = nextRawReply();
          if (raw == null) break;
          controller.add(LinkxControl.decodeReply(raw));
        }
        if (_closed && !controller.isClosed) {
          cancelled = true;
          timer?.cancel();
          unawaited(controller.close());
        }
      } catch (err, stack) {
        controller.addError(err, stack);
      }
    }

    controller = StreamController<LinkxReply>(
      onListen: () {
        if (_closed) {
          unawaited(controller.close());
          return;
        }
        timer = Timer.periodic(interval, (_) => tick());
      },
      onCancel: () {
        cancelled = true;
        timer?.cancel();
      },
    );
    return controller.stream;
  }

  /// 释放 native handle。幂等;之后所有 post/poll 都会抛 [LinkxException]。
  void close() {
    if (_closed) return;
    _closed = true;
    _native.clientFinalizer.detach(this);
    final handle = _handle;
    _handle = nullptr;
    if (handle != nullptr) {
      _native.clientFree(handle);
    }
  }

  Uint8List? _readReply(int timeoutMs) {
    _ensureOpen();
    final out = calloc<LinkxBuf>();
    try {
      final rc = timeoutMs == 0
          ? _native.nextReply(_handle, out)
          : _native.waitReply(_handle, timeoutMs, out);
      if (rc == LinkxErrorCode.noReply) return null;
      if (rc != LinkxErrorCode.reply) {
        throw LinkxException(rc, '读取 Reply 失败', detail: _native.lastError());
      }
      final buf = out.ref;
      if (buf.data == nullptr || buf.len == 0) return Uint8List(0);
      return Uint8List.fromList(buf.data.asTypedList(buf.len));
    } finally {
      _native.replyFree(out);
      calloc.free(out);
    }
  }

  void _ensureOpen() {
    if (_closed || _handle == nullptr) {
      throw LinkxException(LinkxErrorCode.closed, 'LinkxClient 已关闭');
    }
  }
}
