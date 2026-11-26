/// 一个最小可用的 IM demo:同一台设备上同时登录 Alice(1001)与 Bob(1002),
/// 双方通过真实 linkx gateway 完成认证、订阅、发送、Push 接收。
///
/// 数据流:
///   Flutter -> LinkxClient -> liblinkx_ffi.so -> Rust 内核 -> TLS -> gateway
///   gateway -> pusher -> 双方连接 -> Push -> SDK 解出 Record -> UI
///
/// 真机联调(默认 host 127.0.0.1:8080):
///   adb reverse tcp:8080 tcp:8080
///   本机起 e2e 的 authmock/core/gateway
///   flutter run -d `<android-device>`
library;

import 'dart:async';
import 'dart:io';

import 'package:flutter/foundation.dart' show kDebugMode;
import 'package:flutter/material.dart';
import 'package:flutter/services.dart';
import 'package:linkx/linkx.dart';

import 'debug_demo.dart';

/// 连接设置。演示使用 authmock 的固定 token;真实环境可换成认证服务签发的 token。
class ImSettings {
  const ImSettings({
    this.host = '127.0.0.1',
    this.port = 8080,
    this.caPath = '',
    this.insecure = kDebugMode,
  });

  final String host;
  final int port;
  final String caPath;

  /// 仅 debug 可用:跳过证书校验,用于 e2e 自签网关。
  final bool insecure;

  ImSettings copyWith(
      {String? host, int? port, String? caPath, bool? insecure}) {
    return ImSettings(
      host: host ?? this.host,
      port: port ?? this.port,
      caPath: caPath ?? this.caPath,
      insecure: insecure ?? this.insecure,
    );
  }
}

class ImParticipant {
  const ImParticipant({
    required this.name,
    required this.uid,
    required this.token,
    required this.device,
  });

  final String name;
  final int uid;
  final String token;
  final String device;
}

class ChatMessage {
  const ChatMessage({
    required this.seq,
    required this.sender,
    required this.ts,
    required this.text,
    this.content,
    required this.mine,
  });

  final int seq;
  final int sender;
  final int ts;

  /// 纯文本内容,或非文本消息的占位摘要(列表/搜索用)。
  final String text;

  /// 解码后的完整内容。为 null 时(旧消息/解码失败)只能显示 [text]。
  /// 卡片/图片等需要结构化渲染的消息靠它。
  final LinkxContentData? content;
  final bool mine;
}

/// 一个账号的 IM 会话:持有 LinkxClient,处理 NeedToken/Ready/Record,维护消息列表。
class ImSession extends ChangeNotifier {
  ImSession({required this.participant, required this.conv});

  final ImParticipant participant;
  final String conv;

  LinkxClient? _client;
  StreamSubscription<LinkxReply>? _sub;
  LinkxState _state = LinkxState.disconnected;
  String? _error;
  final List<ChatMessage> _messages = <ChatMessage>[];
  final Set<int> _seenSeq = <int>{};
  bool _disposed = false;

  LinkxState get state => _state;
  String? get error => _error;
  bool get ready => _state == LinkxState.ready;
  List<ChatMessage> get messages => List<ChatMessage>.unmodifiable(_messages);

  void _notify() {
    if (!_disposed) notifyListeners();
  }

  Future<void> connect(ImSettings settings) async {
    await disconnect();
    _error = null;
    _state = LinkxState.connecting;
    _notify();
    try {
      String? caPem;
      final caPath = settings.caPath.trim();
      if (caPath.isNotEmpty) {
        final file = File(caPath);
        if (!file.existsSync()) throw StateError('CA 文件不存在: $caPath');
        caPem = await file.readAsString();
      }
      final tls = settings.insecure
          ? const LinkxTlsConfig(webpkiRoots: false, insecureSkipVerify: true)
          : LinkxTlsConfig(webpkiRoots: caPem == null, caPem: caPem);
      final client = LinkxClient.connect(
        LinkxConfig(
          host: settings.host,
          port: settings.port,
          device: participant.device,
          tls: tls,
        ),
      );
      _client = client;
      _sub = client.replies().listen(
        (reply) => _onReply(client, reply),
        onError: (Object err, StackTrace stack) {
          _error = '$err';
          _notify();
        },
      );
      _notify();
    } catch (err) {
      _state = LinkxState.disconnected;
      _error = '连接失败: $err';
      _notify();
    }
  }

  Future<void> disconnect() async {
    final sub = _sub;
    _sub = null;
    await sub?.cancel();
    _client?.close();
    _client = null;
    if (_state != LinkxState.disconnected) {
      _state = LinkxState.disconnected;
      _notify();
    }
  }

  void sendText(String text) {
    final trimmed = text.trim();
    if (trimmed.isEmpty) return;
    final client = _client;
    if (client == null || !ready) {
      _error = '尚未 Ready,无法发送';
      _notify();
      return;
    }
    final cmid =
        'im-${participant.uid}-${DateTime.now().microsecondsSinceEpoch}';
    try {
      client.postRequest(
        SendRequest(
            conv: conv, cmid: cmid, content: LinkxContent.text(trimmed)),
      );
      _error = null;
      _notify();
    } catch (err) {
      _error = '发送失败: $err';
      _notify();
    }
  }

  void _onReply(LinkxClient client, LinkxReply reply) {
    switch (reply) {
      case NeedTokenReply():
        if (participant.token.isEmpty) {
          _error = 'token 为空';
          _notify();
          return;
        }
        try {
          client.postRequest(ProvideTokenRequest(participant.token));
        } catch (err) {
          _error = '提供 token 失败: $err';
          _notify();
        }
      case EventReply(:final event):
        _onEvent(client, event);
      default:
        break;
    }
  }

  void _onEvent(LinkxClient client, LinkxEvent event) {
    switch (event) {
      case StateChangedEvent(:final state):
        _state = state;
        if (state == LinkxState.ready) {
          _error = null;
          try {
            client.postRequest(SubscribeRequest(conv));
          } catch (err) {
            _error = '订阅失败: $err';
          }
        }
        _notify();
      case DeliveredEvent():
        _onDelivered(event);
      case ErrorEvent(:final code, :final msg):
        _error = '服务端错误($code): $msg';
        _notify();
      case SendFailedEvent(:final cmid, :final retryable):
        _error = '发送失败 cmid=$cmid retryable=$retryable';
        _notify();
      case KickedEvent(:final reason):
        _error = '被顶号: $reason';
        _notify();
      case FatalEvent(:final reason):
        _error = '不可恢复: $reason';
        _notify();
      default:
        break;
    }
  }

  void _onDelivered(DeliveredEvent event) {
    if (event.conv != conv || event.seq <= 0) return;
    // 简单 IM 只渲染普通消息;conv_event/revoke 等留给完整业务处理。
    if (event.kind.isNotEmpty && event.kind != 'message') return;
    // 完整解码:文本/卡片/图片都进来,未知类型显示占位而不是静默丢弃。
    final content = LinkxContent.decode(event.payload);
    if (!_seenSeq.add(event.seq)) return;
    _messages.add(
      ChatMessage(
        seq: event.seq,
        sender: event.sender,
        ts: event.ts,
        text: _summaryOf(content),
        content: content,
        mine: event.sender == participant.uid,
      ),
    );
    _messages.sort((a, b) => a.seq.compareTo(b.seq));
    _notify();
  }

  @override
  void dispose() {
    _disposed = true;
    final sub = _sub;
    _sub = null;
    unawaited(sub?.cancel());
    _client?.close();
    _client = null;
    super.dispose();
  }
}

class LinkxImApp extends StatelessWidget {
  const LinkxImApp({
    super.key,
    this.autoConnect = true,
    this.initialSettings = const ImSettings(),
  });

  final bool autoConnect;
  final ImSettings initialSettings;

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'linkx IM Demo',
      theme: ThemeData(colorSchemeSeed: Colors.teal, useMaterial3: true),
      home: ImDemoPage(
          autoConnect: autoConnect, initialSettings: initialSettings),
    );
  }
}

class ImDemoPage extends StatefulWidget {
  const ImDemoPage({
    super.key,
    this.autoConnect = true,
    this.initialSettings = const ImSettings(),
  });

  final bool autoConnect;
  final ImSettings initialSettings;

  @override
  State<ImDemoPage> createState() => _ImDemoPageState();
}

class _ImDemoPageState extends State<ImDemoPage> {
  static const String _conv = 'p:1001:1002';

  late ImSettings _settings;
  late final ImSession _alice;
  late final ImSession _bob;

  @override
  void initState() {
    super.initState();
    _settings = widget.initialSettings;
    _alice = ImSession(
      participant: const ImParticipant(
        name: 'Alice',
        uid: 1001,
        token: 'tk-alice',
        device: 'im-alice',
      ),
      conv: _conv,
    );
    _bob = ImSession(
      participant: const ImParticipant(
        name: 'Bob',
        uid: 1002,
        token: 'tk-bob',
        device: 'im-bob',
      ),
      conv: _conv,
    );
    if (widget.autoConnect) {
      WidgetsBinding.instance.addPostFrameCallback((_) => _connectAll());
    }
  }

  void _connectAll() {
    unawaited(_alice.connect(_settings));
    unawaited(_bob.connect(_settings));
  }

  Future<void> _disconnectAll() async {
    await Future.wait<void>([_alice.disconnect(), _bob.disconnect()]);
  }

  Future<void> _openSettings() async {
    final host = TextEditingController(text: _settings.host);
    final port = TextEditingController(text: '${_settings.port}');
    final caPath = TextEditingController(text: _settings.caPath);
    var insecure = _settings.insecure;
    final result = await showDialog<ImSettings>(
      context: context,
      builder: (ctx) {
        return StatefulBuilder(
          builder: (ctx, setDialogState) {
            return AlertDialog(
              title: const Text('连接设置'),
              content: SingleChildScrollView(
                child: Column(
                  mainAxisSize: MainAxisSize.min,
                  children: [
                    TextField(
                      key: const Key('im-host-field'),
                      controller: host,
                      decoration:
                          const InputDecoration(labelText: 'gateway host'),
                    ),
                    TextField(
                      key: const Key('im-port-field'),
                      controller: port,
                      keyboardType: TextInputType.number,
                      decoration: const InputDecoration(labelText: 'port'),
                    ),
                    TextField(
                      key: const Key('im-ca-field'),
                      controller: caPath,
                      decoration: const InputDecoration(
                        labelText: 'CA PEM 路径(可选;留空用系统根证书)',
                      ),
                    ),
                    if (kDebugMode)
                      SwitchListTile(
                        key: const Key('im-insecure-switch'),
                        contentPadding: EdgeInsets.zero,
                        value: insecure,
                        onChanged: (v) => setDialogState(() => insecure = v),
                        title: const Text('跳过 TLS 校验(仅 debug)'),
                      ),
                    const SizedBox(height: 8),
                    const Text(
                      '演示使用 authmock 的 tk-alice(1001)/tk-bob(1002);'
                      '真机联调先执行 adb reverse tcp:8080 tcp:8080。',
                      style: TextStyle(fontSize: 12),
                    ),
                  ],
                ),
              ),
              actions: [
                TextButton(
                  onPressed: () => Navigator.pop(ctx),
                  child: const Text('取消'),
                ),
                FilledButton(
                  key: const Key('im-settings-save'),
                  onPressed: () {
                    final parsed = int.tryParse(port.text.trim());
                    Navigator.pop(
                      ctx,
                      ImSettings(
                        host: host.text.trim(),
                        port: parsed == null || parsed <= 0 || parsed > 65535
                            ? _settings.port
                            : parsed,
                        caPath: caPath.text.trim(),
                        insecure: insecure,
                      ),
                    );
                  },
                  child: const Text('保存并重连'),
                ),
              ],
            );
          },
        );
      },
    );
    host.dispose();
    port.dispose();
    caPath.dispose();
    if (result == null || !mounted) return;
    setState(() => _settings = result);
    _connectAll();
  }

  void _openDebug() {
    Navigator.of(context).push(
      MaterialPageRoute<void>(builder: (_) => const LinkxDemoPage()),
    );
  }

  @override
  void dispose() {
    _alice.dispose();
    _bob.dispose();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return DefaultTabController(
      length: 2,
      child: Scaffold(
        appBar: AppBar(
          title: const Text('linkx IM Demo'),
          actions: [
            IconButton(
              key: const Key('im-connect'),
              tooltip: '连接',
              onPressed: _connectAll,
              icon: const Icon(Icons.wifi),
            ),
            IconButton(
              key: const Key('im-disconnect'),
              tooltip: '断开',
              onPressed: _disconnectAll,
              icon: const Icon(Icons.wifi_off),
            ),
            IconButton(
              key: const Key('im-settings'),
              tooltip: '设置',
              onPressed: _openSettings,
              icon: const Icon(Icons.settings),
            ),
            IconButton(
              key: const Key('im-debug'),
              tooltip: '调试页',
              onPressed: _openDebug,
              icon: const Icon(Icons.bug_report),
            ),
          ],
          bottom: const TabBar(
            tabs: [
              Tab(key: Key('tab-alice'), text: 'Alice'),
              Tab(key: Key('tab-bob'), text: 'Bob'),
            ],
          ),
        ),
        body: TabBarView(
          children: [
            ChatPane(
              session: _alice,
              settings: _settings,
              inputKey: const Key('alice-input'),
              sendKey: const Key('alice-send'),
              listKey: const Key('alice-messages'),
            ),
            ChatPane(
              session: _bob,
              settings: _settings,
              inputKey: const Key('bob-input'),
              sendKey: const Key('bob-send'),
              listKey: const Key('bob-messages'),
            ),
          ],
        ),
      ),
    );
  }
}

class ChatPane extends StatefulWidget {
  const ChatPane({
    super.key,
    required this.session,
    required this.settings,
    required this.inputKey,
    required this.sendKey,
    required this.listKey,
  });

  final ImSession session;
  final ImSettings settings;
  final Key inputKey;
  final Key sendKey;
  final Key listKey;

  @override
  State<ChatPane> createState() => _ChatPaneState();
}

class _ChatPaneState extends State<ChatPane> {
  final TextEditingController _input = TextEditingController();

  @override
  void dispose() {
    _input.dispose();
    super.dispose();
  }

  void _send() {
    widget.session.sendText(_input.text);
    _input.clear();
  }

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: widget.session,
      builder: (context, _) {
        final session = widget.session;
        final messages = session.messages.reversed.toList(growable: false);
        return Column(
          children: [
            _StatusBar(session: session, settings: widget.settings),
            Expanded(
              child: messages.isEmpty
                  ? Center(
                      child: Text(
                        session.ready
                            ? '还没有消息,发一条试试'
                            : '等待 ${session.participant.name} 连接…',
                        style: Theme.of(context).textTheme.bodyMedium,
                      ),
                    )
                  : ListView.builder(
                      key: widget.listKey,
                      reverse: true,
                      padding: const EdgeInsets.symmetric(
                          horizontal: 12, vertical: 8),
                      itemCount: messages.length,
                      itemBuilder: (context, index) => MessageBubble(
                        message: messages[index],
                      ),
                    ),
            ),
            SafeArea(
              top: false,
              child: Padding(
                padding: const EdgeInsets.fromLTRB(12, 6, 8, 8),
                child: Row(
                  children: [
                    Expanded(
                      child: TextField(
                        key: widget.inputKey,
                        controller: _input,
                        enabled: session.ready,
                        textInputAction: TextInputAction.send,
                        onSubmitted: (_) => _send(),
                        decoration: const InputDecoration(
                          isDense: true,
                          border: OutlineInputBorder(),
                          hintText: '输入消息…',
                        ),
                      ),
                    ),
                    const SizedBox(width: 6),
                    IconButton.filled(
                      key: widget.sendKey,
                      tooltip: '发送',
                      onPressed: session.ready ? _send : null,
                      icon: const Icon(Icons.send),
                    ),
                  ],
                ),
              ),
            ),
          ],
        );
      },
    );
  }
}

class _StatusBar extends StatelessWidget {
  const _StatusBar({required this.session, required this.settings});

  final ImSession session;
  final ImSettings settings;

  @override
  Widget build(BuildContext context) {
    final color = switch (session.state) {
      LinkxState.ready => Colors.green,
      LinkxState.disconnected => Colors.grey,
      LinkxState.kicked || LinkxState.fatal => Colors.red,
      _ => Colors.orange,
    };
    return Container(
      width: double.infinity,
      color: Theme.of(context).colorScheme.surfaceContainerHighest,
      padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Row(
            children: [
              Icon(Icons.circle, size: 10, color: color),
              const SizedBox(width: 6),
              Text(
                '${session.participant.name}(uid=${session.participant.uid}) · '
                '${_stateLabel(session.state)}',
                style: const TextStyle(fontWeight: FontWeight.w600),
              ),
              const Spacer(),
              Text(
                '${settings.host}:${settings.port}',
                style: Theme.of(context).textTheme.bodySmall,
              ),
            ],
          ),
          if (session.error != null)
            Padding(
              padding: const EdgeInsets.only(top: 4, left: 16),
              child: Text(
                session.error!,
                style: const TextStyle(color: Colors.red, fontSize: 12),
              ),
            ),
        ],
      ),
    );
  }

  static String _stateLabel(LinkxState state) => switch (state) {
        LinkxState.ready => 'Ready',
        LinkxState.connecting => '连接中',
        LinkxState.authenticating => '认证中',
        LinkxState.disconnected => '未连接',
        LinkxState.kicked => '被顶号',
        LinkxState.fatal => '不可恢复',
        LinkxState.unspecified => '未知',
      };
}

/// 把结构化内容渲染成气泡正文。
class _BubbleBody extends StatelessWidget {
  const _BubbleBody({required this.message});
  final ChatMessage message;

  @override
  Widget build(BuildContext context) {
    final content = message.content;
    return switch (content) {
      CardContent(:final card) => _CardView(card: card),
      TextContent(:final text) =>
        Text(text, style: const TextStyle(fontSize: 15)),
      ImageContent(:final url) =>
        Text('[图片] ${_shortUrl(url)}', style: const TextStyle(fontSize: 14)),
      FileContent(:final name) => Text('[文件] ${name.isEmpty ? '未命名' : name}',
          style: const TextStyle(fontSize: 14)),
      UnknownContent() => const Text('[当前版本不支持的消息类型]',
          style: TextStyle(fontSize: 14, fontStyle: FontStyle.italic)),
      null => Text(message.text, style: const TextStyle(fontSize: 15)),
    };
  }

  static String _shortUrl(String url) =>
      url.length <= 40 ? url : '${url.substring(0, 37)}…';
}

/// 卡片渲染:标题 + 描述 + 动作按钮。
///
/// 点击按钮把链接复制到剪贴板(demo 不引 url_launcher:示例里能拿到深链就
/// 够了,真实 App 换成打开系统浏览器)。
class _CardView extends StatelessWidget {
  const _CardView({required this.card});
  final LinkxCard card;

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    return Container(
      constraints: const BoxConstraints(minWidth: 180),
      padding: const EdgeInsets.all(8),
      decoration: BoxDecoration(
        border: Border.all(color: scheme.outlineVariant),
        borderRadius: BorderRadius.circular(8),
      ),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          if (card.title.isNotEmpty)
            Text(card.title,
                style:
                    const TextStyle(fontSize: 15, fontWeight: FontWeight.w600)),
          if (card.desc.isNotEmpty) ...[
            const SizedBox(height: 4),
            Text(card.desc, style: const TextStyle(fontSize: 13)),
          ],
          const SizedBox(height: 8),
          Wrap(
            spacing: 8,
            children: [
              for (final action in card.actions)
                OutlinedButton(
                  key: Key('card-action-${action.text}'),
                  onPressed: () => _copyLink(
                      context, action.url.isEmpty ? card.url : action.url),
                  child: Text(action.text.isEmpty ? '打开' : action.text),
                ),
            ],
          ),
        ],
      ),
    );
  }

  void _copyLink(BuildContext context, String url) {
    if (url.isEmpty) return;
    Clipboard.setData(ClipboardData(text: url));
    ScaffoldMessenger.maybeOf(context)?.showSnackBar(
      SnackBar(content: Text('链接已复制: $url')),
    );
  }
}

/// 列表/搜索用的纯文本摘要。
String _summaryOf(LinkxContentData content) => switch (content) {
      TextContent(:final text) => text,
      CardContent(:final card) =>
        card.title.isEmpty ? '[卡片]' : '[卡片] ${card.title}',
      ImageContent() => '[图片]',
      FileContent(:final name) => '[文件]${name.isEmpty ? '' : ' $name'}',
      UnknownContent() => '[当前版本不支持]',
    };

/// 一条消息的气泡。按内容类型渲染:文本/卡片/图片占位/未知占位。
///
/// 公开成独立 widget 是为了能在 widget test 里单独泵它 —— 完整 App 需要
/// 真连接才能出消息,卡片渲染的回归不该依赖那个。
class MessageBubble extends StatelessWidget {
  const MessageBubble({super.key, required this.message});

  final ChatMessage message;

  static String _nameOf(int uid) => switch (uid) {
        1001 => 'Alice',
        1002 => 'Bob',
        _ => 'uid:$uid',
      };

  @override
  Widget build(BuildContext context) {
    final scheme = Theme.of(context).colorScheme;
    final mine = message.mine;
    return Align(
      alignment: mine ? Alignment.centerRight : Alignment.centerLeft,
      child: Container(
        constraints: const BoxConstraints(maxWidth: 320),
        margin: const EdgeInsets.symmetric(vertical: 4),
        padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
        decoration: BoxDecoration(
          color: mine ? scheme.primaryContainer : scheme.surfaceContainerHigh,
          borderRadius: BorderRadius.only(
            topLeft: const Radius.circular(12),
            topRight: const Radius.circular(12),
            bottomLeft: Radius.circular(mine ? 12 : 2),
            bottomRight: Radius.circular(mine ? 2 : 12),
          ),
        ),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            Text(
              mine ? '我' : _nameOf(message.sender),
              style: TextStyle(
                fontSize: 11,
                fontWeight: FontWeight.w600,
                color: scheme.onSurfaceVariant,
              ),
            ),
            const SizedBox(height: 2),
            _BubbleBody(message: message),
            const SizedBox(height: 2),
            Text(
              '#${message.seq} · ${_time(message.ts)}',
              style: TextStyle(fontSize: 10, color: scheme.onSurfaceVariant),
            ),
          ],
        ),
      ),
    );
  }

  static String _time(int ts) {
    if (ts <= 0) return '--:--:--';
    final dt = DateTime.fromMillisecondsSinceEpoch(ts);
    String two(int v) => v.toString().padLeft(2, '0');
    return '${two(dt.hour)}:${two(dt.minute)}:${two(dt.second)}';
  }
}
