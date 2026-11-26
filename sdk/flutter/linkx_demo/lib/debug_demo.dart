import 'dart:async';
import 'dart:io';

import 'package:flutter/foundation.dart' show kDebugMode;
import 'package:flutter/material.dart';
import 'package:linkx/linkx.dart';

class LinkxDemoApp extends StatelessWidget {
  const LinkxDemoApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'linkx Flutter Demo',
      theme: ThemeData(colorSchemeSeed: Colors.indigo, useMaterial3: true),
      home: const LinkxDemoPage(),
    );
  }
}

class LinkxDemoPage extends StatefulWidget {
  const LinkxDemoPage({super.key});

  @override
  State<LinkxDemoPage> createState() => _LinkxDemoPageState();
}

class _LinkxDemoPageState extends State<LinkxDemoPage> {
  final _host = TextEditingController(text: '127.0.0.1');
  final _port = TextEditingController(text: '8080');
  final _token = TextEditingController();
  final _conv = TextEditingController(text: 'p:1001:1002');
  final _caPath = TextEditingController();
  final _message = TextEditingController(text: 'hello from Flutter');

  LinkxClient? _client;
  StreamSubscription<LinkxReply>? _replies;
  final List<String> _logs = [];
  bool _busy = false;
  bool _ready = false;
  bool _insecure = false;

  @override
  void dispose() {
    _replies?.cancel();
    _client?.close();
    _host.dispose();
    _port.dispose();
    _token.dispose();
    _conv.dispose();
    _caPath.dispose();
    _message.dispose();
    super.dispose();
  }

  void _log(String message) {
    if (!mounted) return;
    final now = DateTime.now().toIso8601String().substring(11, 23);
    setState(() => _logs.add('[$now] $message'));
  }

  Future<void> _connect() async {
    if (_busy) return;
    setState(() => _busy = true);
    try {
      await _disconnect(log: false);
      final port = int.tryParse(_port.text.trim());
      if (port == null || port <= 0 || port > 65535) {
        throw const FormatException('端口必须是 1..65535');
      }
      final caPath = _caPath.text.trim();
      String? caPem;
      if (caPath.isNotEmpty) {
        final file = File(caPath);
        if (!file.existsSync()) throw StateError('CA 文件不存在: $caPath');
        caPem = await file.readAsString();
      }
      final client = LinkxClient.connect(
        LinkxConfig(
          host: _host.text.trim(),
          port: port,
          device: 'flutter-demo',
          tls: caPem == null
              ? LinkxTlsConfig(webpkiRoots: true, insecureSkipVerify: _insecure)
              : LinkxTlsConfig(webpkiRoots: false, caPem: caPem),
        ),
      );
      _client = client;
      _replies = client.replies().listen(
            _onReply,
            onError: (Object err, StackTrace stack) => _log('reply 流错误: $err'),
          );
      _log('开始连接 ${_host.text}:$port');
    } catch (err) {
      _log('连接失败: $err');
    } finally {
      if (mounted) setState(() => _busy = false);
    }
  }

  Future<void> _disconnect({bool log = true}) async {
    await _replies?.cancel();
    _replies = null;
    _client?.close();
    _client = null;
    _ready = false;
    if (log) _log('已断开');
  }

  void _onReply(LinkxReply reply) {
    final client = _client;
    if (client == null) return;
    switch (reply) {
      case NeedTokenReply():
        _log('NeedToken -> ProvideToken');
        if (_token.text.isEmpty) {
          _log('token 为空,请在认证服务换取后填入');
        } else {
          client.postRequest(ProvideTokenRequest(_token.text));
        }
      case OpenSocketReply():
        _log('OpenSocket(native driver 内部已处理)');
      case CloseSocketReply(:final reason):
        _log('CloseSocket(${reason.name})');
      case ScheduleTimerReply(:final id, :final afterMs):
        _log('ScheduleTimer(${id.name}, ${afterMs}ms)');
      case CancelTimerReply(:final id):
        _log('CancelTimer(${id.name})');
      case EventReply(:final event):
        _onEvent(event);
      case StoreCmdReply(:final id, :final commandField):
        _log('StoreCmd(id=$id, field=$commandField) — demo 不落盘');
      case FrameReply(:final bytes):
        _log('Frame(${bytes.length} bytes)');
      case UnknownReply(:final field):
        _log('UnknownReply(field=$field)');
    }
  }

  void _onEvent(LinkxEvent event) {
    switch (event) {
      case StateChangedEvent(:final state):
        _ready = state == LinkxState.ready;
        _log('State -> ${state.name}');
        if (_ready && _client != null) {
          _client!.postRequest(SubscribeRequest(_conv.text.trim()));
          _log('已订阅 ${_conv.text.trim()}');
        }
      case SendAckedEvent(:final cmid, :final seq, :final dup):
        _log('SendAcked cmid=$cmid seq=$seq dup=$dup');
      case SendFailedEvent(:final cmid, :final retryable):
        _log('SendFailed cmid=$cmid retryable=$retryable');
      case DeliveredEvent(:final conv, :final seq):
        _log('Delivered conv=$conv seq=$seq');
      case CursorEvent(:final conv, :final lastSeq, :final maxSeq):
        _log('Cursor conv=$conv last=$lastSeq max=$maxSeq');
      case RevokedEvent(:final conv, :final targetSeq, :final revokeSeq):
        _log('Revoked conv=$conv target=$targetSeq by=$revokeSeq');
      case ReadAckedEvent(:final conv, :final lastSeq):
        _log('ReadAcked conv=$conv last=$lastSeq');
      case ErrorEvent(:final code, :final msg):
        _log('Error code=$code msg=$msg');
      case KickedEvent(:final reason):
        _log('Kicked: $reason');
        _ready = false;
      case FatalEvent(:final reason):
        _log('Fatal: $reason');
        _ready = false;
      case HistoryRequestedEvent(:final conv, :final fromSeq):
        _log('HistoryRequested conv=$conv from=$fromSeq');
      case HistoryPageEvent(:final conv, :final records, :final hasMore):
        _log('HistoryPage conv=$conv records=${records.length} more=$hasMore');
      case UnknownEvent(:final field):
        _log('UnknownEvent(field=$field)');
      default:
        // 新增事件没来得及适配时只记日志,不让 demo 编译失败。
        _log('Event ${event.runtimeType}');
    }
    if (mounted) setState(() {});
  }

  void _send() {
    final client = _client;
    if (client == null || !_ready) {
      _log('尚未 Ready,不能发送');
      return;
    }
    final conv = _conv.text.trim();
    final cmid = 'flutter-${DateTime.now().millisecondsSinceEpoch}';
    client.postRequest(
      SendRequest(
          conv: conv, cmid: cmid, content: LinkxContent.text(_message.text)),
    );
    _log('Send conv=$conv cmid=$cmid');
  }

  @override
  Widget build(BuildContext context) {
    final connected = _client != null;
    return Scaffold(
      appBar: AppBar(
        title: const Text('linkx Flutter Demo'),
        actions: [
          Padding(
            padding: const EdgeInsets.only(right: 12),
            child: Center(
              child: Text(
                !connected ? '未连接' : (_ready ? 'Ready' : '连接中'),
                style: TextStyle(
                    color: _ready ? Colors.greenAccent : Colors.white70),
              ),
            ),
          ),
        ],
      ),
      body: LayoutBuilder(
        builder: (context, constraints) {
          final wide = constraints.maxWidth >= 900;
          final form = _buildForm(connected);
          final logs = _buildLogs();
          return Padding(
            padding: const EdgeInsets.all(12),
            child: wide
                ? Row(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Expanded(
                          flex: 2, child: SingleChildScrollView(child: form)),
                      const SizedBox(width: 12),
                      Expanded(flex: 3, child: logs),
                    ],
                  )
                : Column(
                    children: [
                      // 窄屏时表单本身可能比视口高:给它一个可滚动容器,
                      // 而不是让 Column 直接把内容挤出屏幕。
                      Expanded(
                        flex: 3,
                        child: SingleChildScrollView(child: form),
                      ),
                      const SizedBox(height: 12),
                      Expanded(flex: 2, child: logs),
                    ],
                  ),
          );
        },
      ),
    );
  }

  Widget _buildForm(bool connected) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Row(
              children: [
                Expanded(
                  flex: 3,
                  child: TextField(
                    key: const Key('host-field'),
                    controller: _host,
                    decoration: const InputDecoration(labelText: 'host'),
                  ),
                ),
                const SizedBox(width: 8),
                Expanded(
                  flex: 2,
                  child: TextField(
                    key: const Key('port-field'),
                    controller: _port,
                    decoration: const InputDecoration(labelText: 'port'),
                    keyboardType: TextInputType.number,
                  ),
                ),
              ],
            ),
            const SizedBox(height: 8),
            TextField(
              key: const Key('token-field'),
              controller: _token,
              decoration: const InputDecoration(labelText: 'token(认证服务换取)'),
            ),
            const SizedBox(height: 8),
            TextField(
              key: const Key('conv-field'),
              controller: _conv,
              decoration:
                  const InputDecoration(labelText: 'conv_id(例如 p:1001:1002)'),
            ),
            const SizedBox(height: 8),
            TextField(
              controller: _caPath,
              decoration: const InputDecoration(
                labelText: 'CA PEM 路径(可选;留空用系统根证书)',
              ),
            ),
            // release 构建的 Rust 库会拒绝 insecure_skip_verify,所以
            // 这个开关只在 debug 构建里出现,避免生产 UI 给出一个必然失败的选项。
            if (kDebugMode)
              CheckboxListTile(
                key: const Key('insecure-checkbox'),
                contentPadding: EdgeInsets.zero,
                value: _insecure,
                onChanged: (v) => setState(() => _insecure = v ?? false),
                title: const Text('跳过 TLS 校验(仅 debug,用于 e2e 自签证书)'),
              ),
            const SizedBox(height: 8),
            Row(
              children: [
                Expanded(
                  child: FilledButton.icon(
                    key: const Key('connect-button'),
                    onPressed: _busy ? null : _connect,
                    icon: const Icon(Icons.link),
                    label: const Text('连接'),
                  ),
                ),
                const SizedBox(width: 8),
                Expanded(
                  child: OutlinedButton.icon(
                    onPressed: connected ? () => _disconnect() : null,
                    icon: const Icon(Icons.link_off),
                    label: const Text('断开'),
                  ),
                ),
              ],
            ),
            const Divider(height: 24),
            TextField(
              key: const Key('message-field'),
              controller: _message,
              decoration: const InputDecoration(labelText: '消息文本'),
              minLines: 1,
              maxLines: 3,
            ),
            const SizedBox(height: 8),
            FilledButton.tonalIcon(
              key: const Key('send-button'),
              onPressed: _ready ? _send : null,
              icon: const Icon(Icons.send),
              label: const Text('发送'),
            ),
          ],
        ),
      ),
    );
  }

  Widget _buildLogs() {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            Row(
              children: [
                const Text('事件日志',
                    style: TextStyle(fontWeight: FontWeight.bold)),
                const Spacer(),
                IconButton(
                  tooltip: '清空',
                  onPressed: () => setState(_logs.clear),
                  icon: const Icon(Icons.delete_outline),
                ),
              ],
            ),
            Expanded(
              child: Container(
                width: double.infinity,
                padding: const EdgeInsets.all(8),
                decoration: BoxDecoration(
                  color: Theme.of(context).colorScheme.surfaceContainerHighest,
                  borderRadius: BorderRadius.circular(6),
                ),
                child: SingleChildScrollView(
                  reverse: true,
                  child: SelectableText(
                    _logs.isEmpty ? '尚未收到事件' : _logs.join('\n'),
                    style:
                        const TextStyle(fontFamily: 'monospace', fontSize: 12),
                  ),
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }
}
