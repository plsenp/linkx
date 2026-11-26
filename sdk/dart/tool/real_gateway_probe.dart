/// 对真实 linkx gateway 做一次最小联调:
///   TLS 建连 -> NeedToken/token -> AUTH -> Ready -> Subscribe -> Send
///   -> SendAcked -> 自己的 Push(Delivered)。
///
/// 用法(在 sdk/dart 下):
///   dart run tool/real_gateway_probe.dart \
///     --host 127.0.0.1 --port 8080 --token tk-alice \
///     --conv p:1001:1002 --ca ../e2e/tls/cert.pem
///
/// `--ca` 为空时使用系统/Mozilla 根证书;e2e 网关用自签证书,必须传 --ca。
///
/// `--store <path>` 非空时额外验证本地消息库:落盘 -> QueryMessages ->
/// LocalStats -> ClearLocal -> 再查为空。
library;

import 'dart:async';
import 'dart:io';

import 'package:linkx/linkx.dart';

Future<void> main(List<String> argv) async {
  final args = _Args.parse(argv);
  final caPath = args.caPath;
  String? caPem;
  if (caPath != null && caPath.isNotEmpty) {
    final file = File(caPath);
    if (!file.existsSync()) {
      stderr.writeln('CA 文件不存在: $caPath');
      exitCode = 2;
      return;
    }
    caPem = await file.readAsString();
  }

  final config = LinkxConfig(
    host: args.host,
    port: args.port,
    device: args.device,
    tls: args.insecure
        ? const LinkxTlsConfig(webpkiRoots: false, insecureSkipVerify: true)
        : caPem == null
            ? const LinkxTlsConfig(webpkiRoots: true)
            : LinkxTlsConfig(webpkiRoots: false, caPem: caPem),
    storePath: args.storePath,
  );
  stdout.writeln('[probe] config: $config');

  final client = LinkxClient.connect(config);
  final pending = <LinkxReply>[];
  final deadline = DateTime.now().add(args.timeout);

  Future<T> waitFor<T extends LinkxReply>(
      bool Function(T) pred, String what) async {
    while (DateTime.now().isBefore(deadline)) {
      for (var i = 0; i < pending.length; i++) {
        final r = pending[i];
        if (r is T && pred(r)) {
          pending.removeAt(i);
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
        if (event is ErrorEvent) {
          stderr.writeln(
              '[probe] ErrorEvent code=${event.code} msg=${event.msg}');
        } else if (event is FatalEvent) {
          throw StateError('Fatal: ${event.reason}');
        } else if (event is KickedEvent) {
          throw StateError('Kicked: ${event.reason}');
        }
      }
      pending.add(r);
    }
    throw TimeoutException(
        '等待 $what 超时;lastError=${client.native.lastError()}', args.timeout);
  }

  try {
    await waitFor<NeedTokenReply>((_) => true, 'NeedToken');
    stdout.writeln('[probe] NeedToken -> ProvideToken');
    client.postRequest(ProvideTokenRequest(args.token));

    await waitFor<EventReply>(
      (r) =>
          r.event is StateChangedEvent &&
          (r.event as StateChangedEvent).state == LinkxState.ready,
      'StateChanged(Ready)',
    );
    stdout.writeln('[probe] Ready');

    client.postRequest(SubscribeRequest(args.conv));
    final cmid = 'probe-${DateTime.now().millisecondsSinceEpoch}';
    client.postRequest(
      SendRequest(
          conv: args.conv,
          cmid: cmid,
          content: LinkxContent.text(args.message)),
    );
    stdout.writeln('[probe] Send conv=${args.conv} cmid=$cmid');

    final ack = await waitFor<EventReply>(
      (r) =>
          r.event is SendAckedEvent && (r.event as SendAckedEvent).cmid == cmid,
      'SendAcked($cmid)',
    );
    final ackEvent = ack.event as SendAckedEvent;
    stdout.writeln('[probe] SendAcked seq=${ackEvent.seq} dup=${ackEvent.dup}');

    final delivered = await waitFor<EventReply>(
      (r) =>
          r.event is DeliveredEvent &&
          (r.event as DeliveredEvent).conv == args.conv,
      'Delivered(${args.conv})',
    );
    final deliveredEvent = delivered.event as DeliveredEvent;
    stdout.writeln(
        '[probe] Delivered conv=${deliveredEvent.conv} seq=${deliveredEvent.seq}');

    if (args.storePath != null && args.storePath!.isNotEmpty) {
      await _verifyLocalStore(client, waitFor, args.conv, cmid);
    }
    stdout.writeln('[probe] OK');
  } on TimeoutException catch (err) {
    stderr.writeln('[probe] TIMEOUT: ${err.message}');
    stderr.writeln(
        '[probe] 已收到未匹配 reply: ${pending.map((r) => r.runtimeType).join(', ')}');
    exitCode = 1;
  } catch (err, stack) {
    stderr.writeln('[probe] FAILED: $err\n$stack');
    exitCode = 1;
  } finally {
    client.close();
  }
}

/// 本地消息库验证:消息已经由 native 壳落盘,这里走控制协议查询。
Future<void> _verifyLocalStore(
  LinkxClient client,
  Future<T> Function<T extends LinkxReply>(bool Function(T), String) waitFor,
  String conv,
  String cmid,
) async {
  // 1. QueryMessages:刚发出的那条应当在库里。
  client.postRequest(QueryMessagesRequest(conv: conv, limit: 20, reqId: 101));
  final page = await waitFor<EventReply>(
    (r) =>
        r.event is MessageQueryPageEvent &&
        (r.event as MessageQueryPageEvent).reqId == 101,
    'MessageQueryPage(101)',
  );
  final records = (page.event as MessageQueryPageEvent).records;
  final hit = records.where((m) => m.cmid == cmid).toList();
  if (hit.isEmpty) {
    throw StateError('本地库没有找到 cmid=$cmid(共 ${records.length} 条)');
  }
  stdout.writeln('[probe] QueryMessages: ${records.length} 条,命中 cmid=$cmid');

  // 2. LocalStats:消息数与库大小非零。
  client.postRequest(const LocalStatsRequest(reqId: 102));
  final stats = await waitFor<EventReply>(
    (r) =>
        r.event is LocalStatsResultEvent &&
        (r.event as LocalStatsResultEvent).reqId == 102,
    'LocalStatsResult(102)',
  );
  final st = stats.event as LocalStatsResultEvent;
  if (st.msgCount < 1 || st.dbBytes <= 0) {
    throw StateError('LocalStats 异常: count=${st.msgCount} bytes=${st.dbBytes}');
  }
  stdout.writeln('[probe] LocalStats: messages=${st.msgCount} '
      'convs=${st.convCount} bytes=${st.dbBytes} pending=${st.pendingCount}');

  // 3. ClearLocal(按会话)-> 再查为空。
  client.postRequest(ClearLocalRequest(scope: 2, conv: conv, reqId: 103));
  final cleared = await waitFor<EventReply>(
    (r) =>
        r.event is ClearedResultEvent &&
        (r.event as ClearedResultEvent).reqId == 103,
    'ClearedResult(103)',
  );
  final deleted = (cleared.event as ClearedResultEvent).deleted;
  if (deleted < 1) {
    throw StateError('ClearLocal 删除 $deleted 条,want >= 1');
  }
  client.postRequest(QueryMessagesRequest(conv: conv, limit: 20, reqId: 104));
  final emptyPage = await waitFor<EventReply>(
    (r) =>
        r.event is MessageQueryPageEvent &&
        (r.event as MessageQueryPageEvent).reqId == 104,
    'MessageQueryPage(104)',
  );
  final left = (emptyPage.event as MessageQueryPageEvent).records;
  if (left.isNotEmpty) {
    throw StateError('ClearLocal 后仍有 ${left.length} 条');
  }
  stdout.writeln('[probe] ClearLocal: 删除 $deleted 条,再查为空');
}

class _Args {
  _Args({
    required this.host,
    required this.port,
    required this.device,
    required this.token,
    required this.conv,
    required this.message,
    required this.caPath,
    required this.storePath,
    required this.insecure,
    required this.timeout,
  });

  final String host;
  final int port;
  final String device;
  final String token;
  final String conv;
  final String message;
  final String? caPath;
  final String? storePath;
  final bool insecure;
  final Duration timeout;

  static _Args parse(List<String> argv) {
    var host = '127.0.0.1';
    var port = 8080;
    var device = 'dart-probe';
    var token = Platform.environment['LINKX_TOKEN'] ?? '';
    var conv = 'p:1001:1002';
    var message = 'hello from dart';
    String? caPath = Platform.environment['LINKX_CA'];
    String? storePath = Platform.environment['LINKX_STORE'];
    var insecure = false;
    var timeout = const Duration(seconds: 12);

    String? valueAfter(String name, int i) {
      if (i + 1 >= argv.length) return null;
      return argv[i + 1];
    }

    for (var i = 0; i < argv.length; i++) {
      final arg = argv[i];
      switch (arg) {
        case '--host':
          host = valueAfter(arg, i) ?? host;
          i++;
        case '--port':
          port = int.tryParse(valueAfter(arg, i) ?? '') ?? port;
          i++;
        case '--device':
          device = valueAfter(arg, i) ?? device;
          i++;
        case '--token':
          token = valueAfter(arg, i) ?? token;
          i++;
        case '--conv':
          conv = valueAfter(arg, i) ?? conv;
          i++;
        case '--message':
          message = valueAfter(arg, i) ?? message;
          i++;
        case '--ca':
          caPath = valueAfter(arg, i);
          i++;
        case '--store':
          storePath = valueAfter(arg, i);
          i++;
        case '--insecure':
          insecure = true;
        case '--timeout':
          final seconds = int.tryParse(valueAfter(arg, i) ?? '');
          if (seconds != null && seconds > 0) {
            timeout = Duration(seconds: seconds);
          }
          i++;
        default:
          stderr.writeln('未知参数: $arg');
          exit(2);
      }
    }
    if (token.isEmpty) {
      stderr.writeln('缺少 --token(或 LINKX_TOKEN)');
      exit(2);
    }
    return _Args(
      host: host,
      port: port,
      device: device,
      token: token,
      conv: conv,
      message: message,
      caPath: caPath,
      storePath: storePath,
      insecure: insecure,
      timeout: timeout,
    );
  }
}
