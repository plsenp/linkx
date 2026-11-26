/// 媒体上传/下载(HTTP)。
///
/// 为什么走 HTTP 而不是长连接:媒体是几 MB 的二进制,塞进 64KB 上限的帧里
/// 等于自己造一个分段协议;而下载要走系统 HTTP 缓存/断点续传。media 服务
/// 与网关联调时用的是同一套 token(都是用 AuthService 换 uid),所以客户端
/// 不需要第二套凭证。
///
/// 上传成功后拿到的 `url` 是**相对路径**(`/media/<key>`),消息内容里永远
/// 不出现部署拓扑 —— 客户端用 [resolve] 拼成自己配置的域名。
library;

import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

/// 上传结果。`url` 相对路径,[LinkxMedia.resolve] 拼绝对地址。
class LinkxUploadResult {
  const LinkxUploadResult({
    required this.url,
    required this.size,
    required this.sha256,
    required this.mime,
  });

  final String url;
  final int size;
  final String sha256;
  final String mime;
}

/// 媒体服务返回非 2xx 时抛出。`statusCode` 保留服务端语义(401/413/415...)。
class LinkxMediaException implements Exception {
  const LinkxMediaException(this.statusCode, this.message);

  final int statusCode;
  final String message;

  @override
  String toString() => 'LinkxMediaException($statusCode): $message';
}

/// 媒体上传/下载客户端。
///
/// 生命周期归宿主:用完调用 [close]。一个实例可以并发上传(内部每次请求
/// 各自独立);底层的 `HttpClient` 会复用连接。
class LinkxMedia {
  LinkxMedia({
    required this.baseUrl,
    required this.token,
    this.prefix = '/v1/media',
    HttpClient? http,
  }) : _http = http ?? HttpClient();

  /// media 服务的基地址,如 `http://127.0.0.1:8200`。
  final Uri baseUrl;

  /// 与长连接共用的客户端 token。
  final String token;

  /// 挂载前缀,与服务端的 `media.prefix` 一致(默认 `/v1/media`)。
  final String prefix;

  final HttpClient _http;

  /// 服务端接受的 kind(与 `internal/media` 的 switch 一致)。
  static const Set<String> kinds = {'image', 'file', 'audio', 'video'};

  /// 上传一段字节。
  ///
  /// [kind] 决定服务端的魔数校验:`image` 只收图片、`file` 收任意类型。
  /// 传错 kind 会被服务端以 415 拒绝 —— 客户端不要自己猜类型。
  Future<LinkxUploadResult> upload({
    required String kind,
    required List<int> bytes,
    Duration timeout = const Duration(seconds: 30),
  }) async {
    if (!kinds.contains(kind)) {
      throw ArgumentError.value(kind, 'kind', '必须是 $kinds 之一');
    }
    if (bytes.isEmpty) {
      throw ArgumentError.value(bytes, 'bytes', '不能为空');
    }
    final uri = baseUrl.resolve('$prefix/$kind');
    final req = await _http.putUrl(uri).timeout(timeout);
    req.headers.set(HttpHeaders.authorizationHeader, 'Bearer $token');
    // 服务端要求长度已知(流式 PutObject 需要准确 size),显式设置。
    req.headers.contentLength = bytes.length;
    req.add(bytes);

    final resp = await req.close().timeout(timeout);
    final body = await resp.transform(utf8.decoder).join();
    if (resp.statusCode != HttpStatus.ok) {
      throw LinkxMediaException(resp.statusCode, body.trim());
    }
    final json = jsonDecode(body) as Map<String, dynamic>;
    return LinkxUploadResult(
      url: json['url'] as String,
      size: (json['size'] as num).toInt(),
      sha256: (json['sha256'] as String?) ?? '',
      mime: (json['mime'] as String?) ?? '',
    );
  }

  /// 下载。[urlOrKey] 可以是上传返回的相对路径,也可以是裸 key。
  ///
  /// `maxBytes` 兜底:服务端已经限制上传大小,但客户端不应信任响应长度。
  Future<Uint8List> download(
    String urlOrKey, {
    Duration timeout = const Duration(seconds: 30),
    int maxBytes = 32 << 20,
  }) async {
    final uri = resolve(urlOrKey);
    final req = await _http.getUrl(uri).timeout(timeout);
    req.headers.set(HttpHeaders.authorizationHeader, 'Bearer $token');

    final resp = await req.close().timeout(timeout);
    if (resp.statusCode != HttpStatus.ok) {
      final body = await resp.transform(utf8.decoder).join();
      throw LinkxMediaException(resp.statusCode, body.trim());
    }
    final builder = BytesBuilder(copy: false);
    await for (final chunk in resp) {
      builder.add(chunk);
      if (builder.length > maxBytes) {
        _http.close(force: true);
        throw LinkxMediaException(
          resp.statusCode,
          'download 超过 $maxBytes 字节',
        );
      }
    }
    return builder.takeBytes();
  }

  /// 把相对路径/裸 key/绝对 URL 统一成下载地址。
  Uri resolve(String urlOrKey) {
    final parsed = Uri.parse(urlOrKey);
    if (parsed.hasScheme) return parsed;
    if (urlOrKey.startsWith('/')) return baseUrl.resolve(urlOrKey);
    return baseUrl.resolve('$prefix/$urlOrKey');
  }

  /// 关闭底层连接池。
  void close() => _http.close(force: true);
}
