/// C ABI 错误码的 Dart 镜像(与 `sdk/rust/bindings/c/linkx.h` 一致)。
abstract final class LinkxErrorCode {
  static const int ok = 0;
  static const int reply = 1;
  static const int noReply = 0;
  static const int invalidArgument = -1;
  static const int invalidRequest = -2;
  static const int closed = -3;
  static const int panic = -4;
  static const int internal = -5;

  static String describe(int code) {
    return switch (code) {
      ok => 'ok',
      invalidArgument => 'invalid argument',
      invalidRequest => 'invalid request',
      closed => 'client closed',
      panic => 'internal panic',
      internal => 'internal error',
      _ => 'unknown error',
    };
  }
}

/// native 层返回非零/空指针时抛出的异常。
class LinkxException implements Exception {
  LinkxException(this.code, this.message, {this.detail});

  /// C ABI 错误码;`new` 失败时使用 [LinkxErrorCode.invalidArgument] 等有效值。
  final int code;

  /// 稳定的短描述(例如 "invalid request")。
  final String message;

  /// `linkx_last_error()` 的诊断信息;可能为空。
  final String? detail;

  @override
  String toString() {
    final suffix = (detail == null || detail!.isEmpty) ? '' : ': $detail';
    return 'LinkxException($code ${LinkxErrorCode.describe(code)}: $message$suffix)';
  }
}
