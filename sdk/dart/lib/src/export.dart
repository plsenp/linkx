/// 冷数据导出:把「翻到 90 天以前」变成可下载的归档文件。
///
/// 热表只存 90 天,更早的在对象存储里。读取走「建异步任务 → 轮询 → 下载」:
/// 一次读取可能跨多个归档对象、耗时到秒级,塞进普通的历史 List 会拖垮热路径。
///
/// 流程:
/// ```dart
/// final export = LinkxExport.forClient(client,
///     coldBaseUrl: Uri.parse('http://127.0.0.1:9095'), token: token);
/// var task = await export.create(conv: 'g:1');   // 或 direction/seq 锚点
/// task = await export.waitReady(task.taskId);    // 轮询到 READY
/// final page = await export.download(task);      // 解析 gzip JSON 行
/// // page.hasMoreCold → 用 page.lastSeq 作为下一次 create 的 seq 继续翻
/// ```
///
/// **与宿主的事件泵互斥**:本类直接消费 `nextReply()`,调用期间宿主不要
/// 同时 pump(导出是低频操作,建议在进入"加载更早历史"的界面时独占)。
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'client.dart';
import 'control.dart';

/// 导出任务的状态,与 `linkx.history.v1.ExportStatus` 对齐。
enum LinkxExportStatus {
  unspecified(0),
  pending(1),
  running(2),
  ready(3),
  failed(4);

  const LinkxExportStatus(this.wire);
  final int wire;

  static LinkxExportStatus fromWire(int v) =>
      LinkxExportStatus.values.firstWhere((s) => s.wire == v,
          orElse: () => LinkxExportStatus.unspecified);

  bool get isTerminal => this == ready || this == failed;
}

/// 一个导出任务。
class LinkxExportTask {
  const LinkxExportTask({
    required this.taskId,
    required this.status,
    this.rows = 0,
    this.bytes = 0,
    this.firstSeq = 0,
    this.lastSeq = 0,
    this.hasMoreCold = false,
    this.downloadPath = '',
    this.downloadToken = '',
    this.tokenExpiresAt = 0,
    this.objectExpiresAt = 0,
    this.error = '',
  });

  final String taskId;
  final LinkxExportStatus status;

  /// 产出物大小,只在 READY 时有意义。
  final int rows;
  final int bytes;

  /// 本次覆盖的闭区间(升序)。
  final int firstSeq;
  final int lastSeq;

  /// 这个区间之外还有更冷的对象没读。
  final bool hasMoreCold;

  /// 相对下载路径(如 `/v1/cold/export/<id>`),用 [LinkxExport.download] 拼。
  final String downloadPath;

  /// 下载凭证(1 小时过期,过期用 `refresh=true` 重签)。
  final String downloadToken;
  final int tokenExpiresAt;

  /// 之后导出对象被删除,任务需要重建。
  final int objectExpiresAt;

  /// 仅 FAILED 有值:稳定的短标识(permission_denied / cold_data_expired)。
  final String error;

  /// 从网关 `ExportCreateResult` / `ExportGetResult` 的 payload 解出任务。
  ///
  /// 外层是 `{ task = 1 }`,内层才是 `ExportTask`。
  static LinkxExportTask? fromPayload(List<int> payload) {
    try {
      return _fromPayload(payload);
    } on FormatException {
      return null;
    } on RangeError {
      // 畸形/截断的 payload:当作"没有任务",由调用方给明确错误。
      return null;
    }
  }

  static LinkxExportTask? _fromPayload(List<int> payload) {
    final outer = _firstMessage(payload, 1);
    if (outer == null) return null;
    return LinkxExportTask(
      taskId: _string(outer, 1),
      status: LinkxExportStatus.fromWire(_uint(outer, 2)),
      rows: _uint(outer, 3),
      bytes: _uint(outer, 4),
      firstSeq: _uint(outer, 5),
      lastSeq: _uint(outer, 6),
      hasMoreCold: _uint(outer, 7) != 0,
      downloadPath: _string(outer, 8),
      downloadToken: _string(outer, 9),
      tokenExpiresAt: _uint(outer, 10),
      objectExpiresAt: _uint(outer, 11),
      error: _string(outer, 12),
    );
  }
}

/// 导出文件里的一条消息(归档的 JSON 行)。
class LinkxColdMessage {
  const LinkxColdMessage({
    required this.seq,
    required this.ts,
    required this.sender,
    required this.kind,
    required this.body,
  });

  final int seq;
  final int ts;
  final int sender;
  final String kind;

  /// `linkx.msg.v1.Content` 的字节,可用 [LinkxContent.decode] 解码。
  final Uint8List body;

  static LinkxColdMessage fromJson(Map<String, dynamic> json) {
    final raw = json['body'];
    return LinkxColdMessage(
      seq: (json['seq'] as num?)?.toInt() ?? 0,
      ts: (json['ts'] as num?)?.toInt() ?? 0,
      sender: (json['sender'] as num?)?.toInt() ?? 0,
      kind: (json['kind'] as String?) ?? '',
      body: raw is String ? base64Decode(raw) : Uint8List(0),
    );
  }
}

/// 冷读失败。`statusCode` 用于区分「重签令牌(401/404)」与「对象过期(410)」。
class LinkxExportException implements Exception {
  const LinkxExportException(this.message, {this.taskId, this.statusCode});

  final String message;
  final String? taskId;
  final int? statusCode;

  @override
  String toString() =>
      'LinkxExportException(${statusCode ?? '-'}, task=${taskId ?? '-'}): $message';
}

/// 导出传输:本类只依赖「发请求 / 取下一条 reply」两个动作。
///
/// 抽出来是为了可测(不需要 FFI/真网关),`LinkxClient` 由
/// [LinkxExport.forClient] 适配。
abstract interface class LinkxExportTransport {
  void post(LinkxRequest request);
  LinkxReply? next();
}

/// 一次下载的结果。
class LinkxExportPage {
  const LinkxExportPage({required this.messages, required this.task});

  final List<LinkxColdMessage> messages;
  final LinkxExportTask task;

  /// 可继续翻:用 `task.lastSeq` 作为下一次 create 的锚点。
  bool get hasMoreCold => task.hasMoreCold;
}

/// 冷数据导出客户端。
class LinkxExport {
  LinkxExport({
    required this.transport,
    required this.coldBaseUrl,
    required this.token,
    HttpClient? http,
    Duration pollInterval = const Duration(seconds: 1),
  })  : _http = http ?? HttpClient(),
        _pollInterval = pollInterval;

  /// 给 [LinkxClient] 用的便利构造。
  factory LinkxExport.forClient(
    LinkxClient client, {
    required Uri coldBaseUrl,
    required String token,
    HttpClient? http,
    Duration pollInterval = const Duration(seconds: 1),
  }) =>
      LinkxExport(
        transport: _ClientTransport(client),
        coldBaseUrl: coldBaseUrl,
        token: token,
        http: http,
        pollInterval: pollInterval,
      );

  final LinkxExportTransport transport;

  /// 冷读下载端点的地址(对象存储的部署细节,不进协议)。
  final Uri coldBaseUrl;

  /// 与长连接共用的客户端 token(下载端点还会按 uid 做一次成员校验)。
  final String token;

  final HttpClient _http;
  final Duration _pollInterval;
  int _nextReqId = 1;

  /// 建一个导出任务。
  ///
  /// [direction]=1 表示向后(更早),锚点 [seq]=0 表示从冷区边界开始;
  /// [limit] 是单个文件装多少条(0 取服务端默认 500)。
  Future<LinkxExportTask> create({
    required String conv,
    int direction = 1,
    int seq = 0,
    int limit = 500,
    Duration timeout = const Duration(seconds: 10),
  }) async {
    final reqId = _nextReqId++;
    transport.post(ExportCreateRequest(
      conv: conv,
      direction: direction,
      seq: seq,
      limit: limit,
      reqId: reqId,
    ));
    final event = await _awaitResult(reqId, timeout);
    final task = LinkxExportTask.fromPayload(event.payload);
    if (task == null) {
      throw const LinkxExportException('ExportCreateResult 里没有 task');
    }
    return task;
  }

  /// 查任务状态;[refresh]=true 时顺带重签过期的下载令牌。
  Future<LinkxExportTask> getTask(
    String taskId, {
    bool refresh = false,
    Duration timeout = const Duration(seconds: 10),
  }) async {
    final reqId = _nextReqId++;
    transport
        .post(ExportGetRequest(taskId: taskId, refresh: refresh, reqId: reqId));
    final event = await _awaitResult(reqId, timeout);
    final task = LinkxExportTask.fromPayload(event.payload);
    if (task == null) {
      throw LinkxExportException('ExportGetResult 里没有 task', taskId: taskId);
    }
    return task;
  }

  /// 轮询到 READY。服务端建议间隔 1–2 秒(这里默认 1 秒)。
  Future<LinkxExportTask> waitReady(
    String taskId, {
    Duration timeout = const Duration(minutes: 5),
    Duration? interval,
  }) async {
    final deadline = DateTime.now().add(timeout);
    final step = interval ?? _pollInterval;
    while (true) {
      final task = await getTask(taskId);
      if (task.status == LinkxExportStatus.ready) return task;
      if (task.status == LinkxExportStatus.failed) {
        throw LinkxExportException(
          task.error.isEmpty ? '导出任务失败' : task.error,
          taskId: taskId,
        );
      }
      if (DateTime.now().isAfter(deadline)) {
        throw LinkxExportException('等待导出任务超时', taskId: taskId);
      }
      await Future<void>.delayed(step);
    }
  }

  /// 下载导出文件并解析。
  ///
  /// 文件是 gzip 压缩的 JSON 行,每行一条消息(`seq/ts/sender/kind/body`,
  /// body 是 base64 的 Content 字节)。410 表示对象已被清理,需要重建任务。
  Future<LinkxExportPage> download(
    LinkxExportTask task, {
    Duration timeout = const Duration(seconds: 60),
    int maxBytes = 64 << 20,
  }) async {
    if (task.downloadPath.isEmpty) {
      throw LinkxExportException('任务没有下载地址', taskId: task.taskId);
    }
    final uri = coldBaseUrl.resolve(task.downloadPath);
    final req = await _http.getUrl(uri).timeout(timeout);
    req.headers
        .set(HttpHeaders.authorizationHeader, 'Bearer ${task.downloadToken}');

    final resp = await req.close().timeout(timeout);
    if (resp.statusCode == HttpStatus.gone) {
      throw LinkxExportException('导出对象已过期,需要重建任务',
          taskId: task.taskId, statusCode: resp.statusCode);
    }
    if (resp.statusCode != HttpStatus.ok) {
      final body = await resp.transform(utf8.decoder).join();
      throw LinkxExportException(body.trim(),
          taskId: task.taskId, statusCode: resp.statusCode);
    }

    final compressed = BytesBuilder(copy: false);
    await for (final chunk in resp) {
      compressed.add(chunk);
      if (compressed.length > maxBytes) {
        _http.close(force: true);
        throw LinkxExportException('导出文件超过 $maxBytes 字节', taskId: task.taskId);
      }
    }
    final raw = gzip.decode(compressed.takeBytes());
    final messages = <LinkxColdMessage>[];
    for (final line in const LineSplitter().convert(utf8.decode(raw))) {
      if (line.trim().isEmpty) continue;
      final json = jsonDecode(line);
      if (json is Map<String, dynamic>) {
        messages.add(LinkxColdMessage.fromJson(json));
      }
    }
    return LinkxExportPage(messages: messages, task: task);
  }

  /// 关闭底层下载连接池。
  void close() => _http.close(force: true);

  /// 发请求后等匹配 reqId 的 ExportResultEvent。
  Future<ExportResultEvent> _awaitResult(int reqId, Duration timeout) async {
    final deadline = DateTime.now().add(timeout);
    while (DateTime.now().isBefore(deadline)) {
      final reply = transport.next();
      if (reply is EventReply) {
        final event = reply.event;
        if (event is ExportResultEvent && event.reqId == reqId) {
          return event;
        }
        if (event is ErrorEvent) {
          throw LinkxExportException(event.msg, statusCode: event.code);
        }
        if (event is FatalEvent) {
          throw LinkxExportException('内核致命错误: ${event.reason}');
        }
      }
      await Future<void>.delayed(const Duration(milliseconds: 2));
    }
    throw LinkxExportException('等待导出结果超时', statusCode: null);
  }
}

class _ClientTransport implements LinkxExportTransport {
  _ClientTransport(this._client);
  final LinkxClient _client;

  @override
  void post(LinkxRequest request) => _client.postRequest(request);

  @override
  LinkxReply? next() => _client.nextReply();
}

// ---- 最小 protobuf 读取(只覆盖 ExportTask 的字段) ----

Uint8List? _firstMessage(List<int> payload, int wantField) {
  final r = _Reader(payload);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (wire != 2) {
      r.skip(wire);
      continue;
    }
    final body = r.bytes();
    if (field == wantField) return body;
  }
  return null;
}

String _string(List<int> payload, int wantField) {
  final b = _firstMessage(payload, wantField);
  if (b == null) return '';
  return utf8.decode(b, allowMalformed: true);
}

int _uint(List<int> payload, int wantField) {
  final r = _Reader(payload);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (wire == 0) {
      final v = r.varint();
      if (field == wantField) return v;
    } else {
      r.skip(wire);
    }
  }
  return 0;
}

class _Reader {
  _Reader(this._bytes) : _pos = 0;
  final List<int> _bytes;
  int _pos;

  bool get done => _pos >= _bytes.length;

  int varint() {
    var shift = 0;
    var value = 0;
    while (true) {
      final b = _bytes[_pos++];
      value |= (b & 0x7f) << shift;
      if (b & 0x80 == 0) return value;
      shift += 7;
    }
  }

  Uint8List bytes() {
    final len = varint();
    final out = Uint8List.fromList(_bytes.sublist(_pos, _pos + len));
    _pos += len;
    return out;
  }

  void skip(int wire) {
    switch (wire) {
      case 0:
        varint();
      case 1:
        _pos += 8;
      case 2:
        final len = varint();
        _pos += len;
      case 5:
        _pos += 4;
      default:
        throw FormatException('bad wire type $wire');
    }
  }
}
