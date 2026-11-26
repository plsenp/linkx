import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:linkx/linkx.dart';
import 'package:test/test.dart';

/// 记录发出去的请求,按队列回放 reply。
class FakeTransport implements LinkxExportTransport {
  final List<LinkxRequest> posted = [];
  final List<LinkxReply> replies = [];

  @override
  void post(LinkxRequest request) => posted.add(request);

  @override
  LinkxReply? next() => replies.isEmpty ? null : replies.removeAt(0);
}

List<int> _varint(int v) {
  final out = <int>[];
  var cur = v;
  while (cur >= 0x80) {
    out.add((cur & 0x7f) | 0x80);
    cur >>>= 7;
  }
  out.add(cur);
  return out;
}

List<int> _tag(int field, int wire) => _varint((field << 3) | wire);

List<int> _bytesField(int field, List<int> body) =>
    [..._tag(field, 2), ..._varint(body.length), ...body];

List<int> _stringField(int field, String s) =>
    _bytesField(field, utf8.encode(s));

List<int> _uintField(int field, int v) => [..._tag(field, 0), ..._varint(v)];

/// 拼一个 `ExportCreateResult{ task = 1 }` 的 payload。
Uint8List exportPayload({
  String taskId = 'task-1',
  int status = 3, // READY
  int rows = 10,
  int bytes = 1024,
  int firstSeq = 1,
  int lastSeq = 10,
  bool hasMoreCold = false,
  String downloadPath = '/v1/cold/export/task-1',
  String downloadToken = 'dt-1',
  String error = '',
}) {
  final task = <int>[
    ..._stringField(1, taskId),
    ..._uintField(2, status),
    ..._uintField(3, rows),
    ..._uintField(4, bytes),
    ..._uintField(5, firstSeq),
    ..._uintField(6, lastSeq),
    ..._uintField(7, hasMoreCold ? 1 : 0),
    if (downloadPath.isNotEmpty) ..._stringField(8, downloadPath),
    if (downloadToken.isNotEmpty) ..._stringField(9, downloadToken),
    ..._uintField(10, 1700000000000),
    ..._uintField(11, 1700003600000),
    if (error.isNotEmpty) ..._stringField(12, error),
  ];
  return Uint8List.fromList(_bytesField(1, task));
}

EventReply exportReply(int reqId, Uint8List payload) =>
    EventReply(ExportResultEvent(reqId: reqId, ok: true, payload: payload));

void main() {
  group('LinkxExportTask 解析', () {
    test('从 ExportCreateResult 解出全部字段', () {
      final task = LinkxExportTask.fromPayload(exportPayload(
        taskId: 't-9',
        status: 3,
        rows: 100,
        bytes: 2048,
        firstSeq: 5,
        lastSeq: 50,
        hasMoreCold: true,
        downloadPath: '/v1/cold/export/t-9',
        downloadToken: 'tok',
      ));
      expect(task, isNotNull);
      expect(task!.taskId, 't-9');
      expect(task.status, LinkxExportStatus.ready);
      expect(task.rows, 100);
      expect(task.bytes, 2048);
      expect(task.firstSeq, 5);
      expect(task.lastSeq, 50);
      expect(task.hasMoreCold, true);
      expect(task.downloadPath, '/v1/cold/export/t-9');
      expect(task.downloadToken, 'tok');
    });

    test('畸形 payload 返回 null', () {
      expect(LinkxExportTask.fromPayload([0x08]), isNull);
    });
  });

  group('create / waitReady', () {
    late FakeTransport transport;
    late LinkxExport export;

    setUp(() {
      transport = FakeTransport();
      export = LinkxExport(
        transport: transport,
        coldBaseUrl: Uri.parse('http://127.0.0.1:1'),
        token: 'tk',
        pollInterval: const Duration(milliseconds: 1),
      );
    });

    tearDown(() => export.close());

    test('create 发 ExportCreateRequest 并解析任务', () async {
      transport.replies.add(exportReply(1, exportPayload(taskId: 't1')));
      final task = await export.create(conv: 'g:1');
      expect(task.taskId, 't1');

      final req = transport.posted.single as ExportCreateRequest;
      expect(req.conv, 'g:1');
      expect(req.direction, 1);
      expect(req.limit, 500);
      expect(req.reqId, 1);
    });

    test('waitReady 轮询到 READY', () async {
      transport.replies
          .add(exportReply(1, exportPayload(status: 1))); // PENDING
      transport.replies
          .add(exportReply(2, exportPayload(status: 2))); // RUNNING
      transport.replies.add(exportReply(3, exportPayload(status: 3))); // READY
      final task = await export.waitReady('t1');
      expect(task.status, LinkxExportStatus.ready);
      expect(transport.posted, hasLength(3));
    });

    test('任务 FAILED 时抛异常并带 error 标识', () async {
      transport.replies.add(
          exportReply(1, exportPayload(status: 4, error: 'cold_data_expired')));
      await expectLater(
        export.waitReady('t1'),
        throwsA(isA<LinkxExportException>()
            .having((e) => e.message, 'message', 'cold_data_expired')),
      );
    });

    test('错误帧转成异常', () async {
      transport.replies
          .add(EventReply(const ErrorEvent(code: 7, msg: 'conv is required')));
      await expectLater(
        export.create(conv: ''),
        throwsA(
            isA<LinkxExportException>().having((e) => e.statusCode, 'code', 7)),
      );
    });

    test('getTask(refresh) 请求带重签标记', () async {
      transport.replies.add(exportReply(1, exportPayload(status: 3)));
      await export.getTask('t1', refresh: true);
      final req = transport.posted.single as ExportGetRequest;
      expect(req.taskId, 't1');
      expect(req.refresh, true);
    });
  });

  group('download', () {
    late HttpServer server;
    late FakeTransport transport;
    late LinkxExport export;
    String? seenAuth;

    setUp(() async {
      transport = FakeTransport();
      server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((req) async {
        seenAuth = req.headers.value(HttpHeaders.authorizationHeader);
        final body = Uint8List.fromList(utf8.encode([
          jsonEncode({
            'seq': 1,
            'sender': 1001,
            'kind': '',
            'body': base64Encode(LinkxContent.text('冷数据')),
            'ts': 123,
          }),
          jsonEncode({
            'seq': 2,
            'sender': 1002,
            'kind': 'conv_event',
            'body': base64Encode([1, 2, 3]),
            'ts': 124,
          }),
        ].join('\n')));
        req.response.headers.contentType = ContentType('application', 'gzip');
        req.response.add(gzip.encode(body));
        await req.response.close();
      });
      export = LinkxExport(
        transport: transport,
        coldBaseUrl: Uri.parse('http://127.0.0.1:${server.port}'),
        token: 'tk',
      );
    });

    tearDown(() async {
      export.close();
      await server.close(force: true);
    });

    test('解 gzip + JSON 行,body 是 base64 的 Content', () async {
      final task = LinkxExportTask.fromPayload(exportPayload())!;
      final page = await export.download(task);

      expect(seenAuth, 'Bearer dt-1');
      expect(page.messages, hasLength(2));
      expect(page.messages.first.seq, 1);
      expect(page.messages.first.sender, 1001);
      final content = LinkxContent.decode(page.messages.first.body);
      expect(content is TextContent && content.text == '冷数据', true);
      expect(page.messages.last.kind, 'conv_event');
    });

    test('对象过期(410)给出可识别的异常', () async {
      await server.close(force: true);
      server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      server.listen((req) async {
        req.response.statusCode = HttpStatus.gone;
        await req.response.close();
      });
      final export2 = LinkxExport(
        transport: transport,
        coldBaseUrl: Uri.parse('http://127.0.0.1:${server.port}'),
        token: 'tk',
      );
      addTearDown(export2.close);
      final task = LinkxExportTask.fromPayload(exportPayload())!;
      await expectLater(
        export2.download(task),
        throwsA(isA<LinkxExportException>()
            .having((e) => e.statusCode, 'status', 410)),
      );
    });

    test('没有下载地址的任务直接拒绝', () async {
      final task =
          LinkxExportTask.fromPayload(exportPayload(downloadPath: ''))!;
      await expectLater(
        export.download(task),
        throwsA(isA<LinkxExportException>()),
      );
    });
  });
}
