import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:linkx/linkx.dart';
import 'package:test/test.dart';

/// 一个最小的 media 服务替身:与 `internal/media` 的对外行为一致(PUT 返回
/// JSON、GET 返回字节、Bearer 校验),但不做魔数验证。
class _FakeMedia {
  late HttpServer _server;
  final storage = <String, Uint8List>{};
  String? seenAuth;
  int? seenContentLength;

  Uri get baseUrl => Uri.parse('http://127.0.0.1:${_server.port}');

  Future<void> start() async {
    _server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
    _server.listen((req) async {
      seenAuth = req.headers.value(HttpHeaders.authorizationHeader);
      if (req.method == 'PUT' && req.uri.path.startsWith('/v1/media/')) {
        seenContentLength = req.contentLength;
        final body = await _collect(req);
        if (req.headers.value(HttpHeaders.authorizationHeader) != 'Bearer tk') {
          req.response.statusCode = HttpStatus.unauthorized;
          await req.response.close();
          return;
        }
        if (body.isEmpty) {
          req.response.statusCode = HttpStatus.badRequest;
          await req.response.close();
          return;
        }
        const key = 'k1';
        storage[key] = body;
        req.response.headers.contentType = ContentType.json;
        req.response.write(jsonEncode({
          'url': '/v1/media/$key',
          'size': body.length,
          'sha256': 'abc',
          'mime': 'image/png',
        }));
        await req.response.close();
        return;
      }
      if (req.method == 'GET' && req.uri.path.startsWith('/v1/media/')) {
        if (req.headers.value(HttpHeaders.authorizationHeader) != 'Bearer tk') {
          req.response.statusCode = HttpStatus.unauthorized;
          await req.response.close();
          return;
        }
        final key = req.uri.pathSegments.last;
        final bytes = storage[key];
        if (bytes == null) {
          req.response.statusCode = HttpStatus.notFound;
          await req.response.close();
          return;
        }
        req.response.add(bytes);
        await req.response.close();
        return;
      }
      req.response.statusCode = HttpStatus.notFound;
      await req.response.close();
    });
  }

  Future<void> stop() => _server.close(force: true);
}

Future<Uint8List> _collect(HttpRequest req) async {
  final builder = BytesBuilder(copy: false);
  await for (final chunk in req) {
    builder.add(chunk);
  }
  return builder.takeBytes();
}

void main() {
  late _FakeMedia media;
  late LinkxMedia client;

  setUp(() async {
    media = _FakeMedia();
    await media.start();
    client = LinkxMedia(baseUrl: media.baseUrl, token: 'tk');
  });

  tearDown(() async {
    client.close();
    await media.stop();
  });

  test('上传返回 url/size/mime,并带 Authorization', () async {
    final bytes = Uint8List.fromList([0x89, 0x50, 0x4e, 0x47]); // PNG 头
    final result = await client.upload(kind: 'image', bytes: bytes);

    expect(result.url, '/v1/media/k1');
    expect(result.size, 4);
    expect(result.mime, 'image/png');
    expect(media.seenAuth, 'Bearer tk');
    expect(media.seenContentLength, 4, reason: '服务端要求长度已知');
    expect(media.storage['k1'], bytes);
  });

  test('下载相对路径并校验字节', () async {
    final bytes = Uint8List.fromList(List.generate(64, (i) => i));
    await client.upload(kind: 'file', bytes: bytes);

    final got = await client.download('/v1/media/k1');
    expect(got, bytes);

    // 裸 key 也能解析。
    expect(await client.download('k1'), bytes);
  });

  test('401 抛 LinkxMediaException', () async {
    final bad = LinkxMedia(baseUrl: media.baseUrl, token: 'wrong');
    await expectLater(
      bad.upload(kind: 'image', bytes: Uint8List.fromList([1])),
      throwsA(isA<LinkxMediaException>()
          .having((e) => e.statusCode, 'status', 401)),
    );
    bad.close();
  });

  test('超过 maxBytes 的下载被拒', () async {
    await client.upload(kind: 'file', bytes: Uint8List(100));
    await expectLater(
      client.download('/v1/media/k1', maxBytes: 10),
      throwsA(isA<LinkxMediaException>()),
    );
  });

  test('resolve 三种输入形态', () {
    expect(client.resolve('/v1/media/k1').toString(),
        'http://127.0.0.1:${media.baseUrl.port}/v1/media/k1');
    expect(client.resolve('k1').toString(),
        'http://127.0.0.1:${media.baseUrl.port}/v1/media/k1');
    expect(client.resolve('https://cdn.example/k1').toString(),
        'https://cdn.example/k1');
  });

  test('非法 kind / 空字节是本地参数错误', () {
    expect(
      () => client.upload(kind: 'exe', bytes: Uint8List(1)),
      throwsA(isA<ArgumentError>()),
    );
    expect(
      () => client.upload(kind: 'image', bytes: Uint8List(0)),
      throwsA(isA<ArgumentError>()),
    );
  });
}
