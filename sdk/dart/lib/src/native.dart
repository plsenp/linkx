/// C ABI 的 Dart FFI 映射。
///
/// 所有导出符号与 `sdk/rust/bindings/c/linkx.h` 一一对应。native 层只负责
/// 调用与内存布局,不做协议解释;协议解释在 `control.dart`。
library;

import 'dart:ffi';
import 'dart:io';

import 'package:ffi/ffi.dart';

import 'errors.dart';

/// `LinkxBuf` 的 Dart 镜像:`data/len/cap` 必须与 C 头文件完全一致。
final class LinkxBuf extends Struct {
  external Pointer<Uint8> data;

  @Size()
  external int len;

  @Size()
  external int cap;
}

typedef _NewClientNative = Pointer<Void> Function(
  Pointer<Utf8> host,
  Uint16 port,
  Pointer<Utf8> device,
);
typedef _NewClientDart = Pointer<Void> Function(
    Pointer<Utf8> host, int port, Pointer<Utf8> device);
typedef _NewClientConfigNative = Pointer<Void> Function(
    Pointer<Utf8> configJson);
typedef _NewClientConfigDart = Pointer<Void> Function(Pointer<Utf8> configJson);
typedef _PostNative = Int32 Function(
    Pointer<Void> client, Pointer<Uint8> request, Size len);
typedef _PostDart = int Function(
    Pointer<Void> client, Pointer<Uint8> request, int len);
typedef _NextReplyNative = Int32 Function(
    Pointer<Void> client, Pointer<LinkxBuf> out);
typedef _NextReplyDart = int Function(
    Pointer<Void> client, Pointer<LinkxBuf> out);
typedef _WaitReplyNative = Int32 Function(
  Pointer<Void> client,
  Uint32 timeoutMs,
  Pointer<LinkxBuf> out,
);
typedef _WaitReplyDart = int Function(
    Pointer<Void> client, int timeoutMs, Pointer<LinkxBuf> out);
typedef _ReplyFreeNative = Void Function(Pointer<LinkxBuf> reply);
typedef _ReplyFreeDart = void Function(Pointer<LinkxBuf> reply);
typedef _ClientFreeNative = Void Function(Pointer<Void> client);
typedef _ClientFreeDart = void Function(Pointer<Void> client);
typedef _LastErrorNative = Pointer<Utf8> Function();
typedef _AbiVersionNative = Uint32 Function();
typedef _AbiVersionDart = int Function();
typedef _VersionNative = Pointer<Utf8> Function();

/// 已加载的 native 库与函数指针。一个进程通常只用一个实例。
class LinkxNative {
  LinkxNative._(this._lib)
      : _clientNew = _lib.lookupFunction<_NewClientNative, _NewClientDart>(
            'linkx_client_new'),
        _clientNewWithConfig =
            _lib.lookupFunction<_NewClientConfigNative, _NewClientConfigDart>(
          'linkx_client_new_with_config',
        ),
        _post =
            _lib.lookupFunction<_PostNative, _PostDart>('linkx_client_post'),
        _nextReply = _lib.lookupFunction<_NextReplyNative, _NextReplyDart>(
          'linkx_client_next_reply',
        ),
        _waitReply = _lib.lookupFunction<_WaitReplyNative, _WaitReplyDart>(
          'linkx_client_wait_reply',
        ),
        _replyFree = _lib.lookupFunction<_ReplyFreeNative, _ReplyFreeDart>(
            'linkx_reply_free'),
        _clientFree = _lib.lookupFunction<_ClientFreeNative, _ClientFreeDart>(
          'linkx_client_free',
        ),
        _lastError = _lib.lookupFunction<_LastErrorNative, _LastErrorNative>(
            'linkx_last_error'),
        _abiVersion = _lib.lookupFunction<_AbiVersionNative, _AbiVersionDart>(
            'linkx_abi_version'),
        _version = _lib
            .lookupFunction<_VersionNative, _VersionNative>('linkx_version') {
    _clientFinalizer = NativeFinalizer(
      _lib.lookup<NativeFunction<Void Function(Pointer<Void>)>>(
          'linkx_client_free'),
    );
    final abi = _abiVersion();
    if (abi != supportedAbiVersion) {
      throw LinkxException(
        LinkxErrorCode.invalidArgument,
        'C ABI 版本不匹配',
        detail: 'header/native=$supportedAbiVersion, library=$abi',
      );
    }
  }

  /// 本 Dart 绑定编码时对应的 C ABI 主版本。
  static const int supportedAbiVersion = 1;

  final DynamicLibrary _lib;
  late final Pointer<Void> Function(Pointer<Utf8>, int, Pointer<Utf8>)
      _clientNew;
  late final Pointer<Void> Function(Pointer<Utf8>) _clientNewWithConfig;
  late final int Function(Pointer<Void>, Pointer<Uint8>, int) _post;
  late final int Function(Pointer<Void>, Pointer<LinkxBuf>) _nextReply;
  late final int Function(Pointer<Void>, int, Pointer<LinkxBuf>) _waitReply;
  late final void Function(Pointer<LinkxBuf>) _replyFree;
  late final void Function(Pointer<Void>) _clientFree;
  late final Pointer<Utf8> Function() _lastError;
  late final int Function() _abiVersion;
  late final Pointer<Utf8> Function() _version;
  late final NativeFinalizer _clientFinalizer;

  static LinkxNative? _instance;

  /// 进程级单例。第一次访问时按 `LINKX_FFI_LIB` / 工作区路径 / 平台默认名加载。
  static LinkxNative get instance => _instance ??= LinkxNative.open();

  /// 显式加载(测试或 Flutter 里需要指定 dylib/so 路径时)。
  ///
  /// [path] 为空时依次尝试:
  ///   1. 环境变量 `LINKX_FFI_LIB`;
  ///   2. 从当前目录向上找 `sdk/rust/target/{debug,release}/liblinkx_ffi.*`;
  ///   3. 平台默认库名(`liblinkx_ffi.so` / `.dylib` / `.dll`);
  ///   4. iOS 用 `DynamicLibrary.process()`(静态链接进 App)。
  factory LinkxNative.open([String? path]) {
    final explicit = path ?? Platform.environment['LINKX_FFI_LIB'];
    if (explicit != null && explicit.isNotEmpty) {
      return LinkxNative._(DynamicLibrary.open(explicit));
    }
    final discovered = _discoverWorkspaceLibrary();
    if (discovered != null) {
      return LinkxNative._(DynamicLibrary.open(discovered));
    }
    if (Platform.isIOS) {
      return LinkxNative._(DynamicLibrary.process());
    }
    return LinkxNative._(DynamicLibrary.open(_defaultLibraryName));
  }

  /// 测试/热重载时重置单例(不会释放已创建的 handle)。
  static void resetInstanceForTest() => _instance = null;

  int abiVersion() => _abiVersion();

  String version() => _readString(_version());

  String lastError() => _readString(_lastError());

  Pointer<Void> createClient(String host, int port, String device) {
    final hostPtr = host.toNativeUtf8();
    final devicePtr = device.toNativeUtf8();
    try {
      final handle = _clientNew(hostPtr, port, devicePtr);
      if (handle == nullptr) {
        throw LinkxException(
          LinkxErrorCode.invalidArgument,
          '创建 LinkxClient 失败',
          detail: lastError(),
        );
      }
      return handle;
    } finally {
      calloc.free(hostPtr);
      calloc.free(devicePtr);
    }
  }

  Pointer<Void> createClientWithJson(String configJson) {
    final jsonPtr = configJson.toNativeUtf8();
    try {
      final handle = _clientNewWithConfig(jsonPtr);
      if (handle == nullptr) {
        throw LinkxException(
          LinkxErrorCode.invalidArgument,
          '创建 LinkxClient 失败',
          detail: lastError(),
        );
      }
      return handle;
    } finally {
      calloc.free(jsonPtr);
    }
  }

  void post(Pointer<Void> client, Pointer<Uint8> request, int len) {
    final rc = _post(client, request, len);
    if (rc != LinkxErrorCode.ok) {
      throw LinkxException(rc, 'post 失败', detail: lastError());
    }
  }

  int nextReply(Pointer<Void> client, Pointer<LinkxBuf> out) =>
      _nextReply(client, out);

  int waitReply(Pointer<Void> client, int timeoutMs, Pointer<LinkxBuf> out) =>
      _waitReply(client, timeoutMs, out);

  void replyFree(Pointer<LinkxBuf> reply) => _replyFree(reply);

  void clientFree(Pointer<Void> client) => _clientFree(client);

  NativeFinalizer get clientFinalizer => _clientFinalizer;

  static String _readString(Pointer<Utf8> ptr) {
    if (ptr == nullptr) return '';
    return ptr.toDartString();
  }

  static String get _defaultLibraryName {
    if (Platform.isMacOS || Platform.isIOS) return 'liblinkx_ffi.dylib';
    if (Platform.isWindows) return 'linkx_ffi.dll';
    return 'liblinkx_ffi.so';
  }

  /// 开发机从 `sdk/dart` 跑测试时,向上找 Rust 的 target 目录。
  /// 打包后的 Flutter App 不走这里(由平台把库放进可加载路径 / 进程)。
  static String? _discoverWorkspaceLibrary() {
    var dir = Directory.current.absolute;
    for (var depth = 0; depth < 8; depth++) {
      for (final profile in const ['debug', 'release']) {
        final candidate =
            File('${dir.path}/sdk/rust/target/$profile/$_defaultLibraryName');
        if (candidate.existsSync()) return candidate.path;
      }
      final parent = dir.parent;
      if (parent.path == dir.path) break;
      dir = parent;
    }
    return null;
  }
}
