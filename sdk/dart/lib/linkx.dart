/// linkx 客户端 Dart/Flutter SDK 的公开入口。
///
/// 跨 FFI 的协议是 `linkx.sdk.v1.Request/Reply` 字节;本包提供:
///   - [LinkxClient]:handle 生命周期 + 非阻塞/带超时 poll;
///   - [LinkxControl] / [LinkxRequest] / [LinkxReply]:控制协议编解码;
///   - [LinkxConfig] / [LinkxTlsConfig] / [LinkxProxyConfig]:连接配置;
///   - [LinkxMedia]:媒体上传/下载(HTTP,与长连接共用 token);
///   - [LinkxExport]:冷数据导出(建任务 → 轮询 → 下载);
///   - [LinkxNative]:底层 C ABI 加载(测试或多 dylib 场景显式指定)。
library;

export 'src/client.dart' show LinkxClient;
export 'src/config.dart' show LinkxConfig, LinkxProxyConfig, LinkxTlsConfig;
export 'src/control.dart';
export 'src/errors.dart' show LinkxErrorCode, LinkxException;
export 'src/export.dart';
export 'src/media.dart' show LinkxMedia, LinkxMediaException, LinkxUploadResult;
export 'src/native.dart' show LinkxBuf, LinkxNative;
