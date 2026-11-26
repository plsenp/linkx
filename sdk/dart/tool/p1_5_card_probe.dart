/// P1.5 联调探针:验证 oax 发出的「待办卡片」经 linkx 到达客户端并可解码。
///
/// 链路:oax dispatcher(OAX_IM_OUTBOUND=card)→ linkx SendAsService →
/// 会话 `p:<bot>:<user>` → 客户端 History.List 拉回 → LinkxContent.decode
/// 得到 CardContent(标题/描述/动作),交给 UI 渲染。
///
/// 用法:
///   dart run tool/p1_5_card_probe.dart --token "$OAX_TOKEN" --conv p:2001:10000001 --insecure
///
/// 校验顺序与 UI 一致:解码 → 断言是卡片 → 断言标题/动作非空。
library;

import 'dart:async';
import 'dart:io';

import 'package:linkx/linkx.dart';

Future<void> main(List<String> argv) async {
  var host = '127.0.0.1';
  var port = 8080;
  var token = Platform.environment['OAX_TOKEN'] ?? '';
  var conv = 'p:2001:10000001';
  var insecure = false;
  for (var i = 0; i < argv.length; i++) {
    switch (argv[i]) {
      case '--host':
        host = argv[++i];
      case '--port':
        port = int.parse(argv[++i]);
      case '--token':
        token = argv[++i];
      case '--conv':
        conv = argv[++i];
      case '--insecure':
        insecure = true;
    }
  }
  if (token.isEmpty) {
    stderr.writeln('缺少 --token 或 OAX_TOKEN');
    exitCode = 2;
    return;
  }

  final client = LinkxClient.connect(LinkxConfig(
    host: host,
    port: port,
    device: 'p1_5-card-probe',
    tls: insecure
        ? const LinkxTlsConfig(webpkiRoots: false, insecureSkipVerify: true)
        : const LinkxTlsConfig(webpkiRoots: true),
  ));

  var ready = false;
  HistoryPageEvent? page;
  try {
    final deadline = DateTime.now().add(const Duration(seconds: 10));
    var requested = false;
    while (DateTime.now().isBefore(deadline)) {
      final r = client.nextReply();
      if (r == null) {
        await Future<void>.delayed(const Duration(milliseconds: 5));
        continue;
      }
      if (r is NeedTokenReply) {
        client.postRequest(ProvideTokenRequest(token));
        continue;
      }
      if (r is EventReply) {
        final e = r.event;
        if (e is StateChangedEvent && e.state == LinkxState.ready) {
          ready = true;
          if (!requested) {
            requested = true;
            client.postRequest(HistoryRequest(conv: conv, reqId: 1, limit: 20));
          }
          continue;
        }
        if (e is HistoryPageEvent && e.reqId == 1) {
          page = e;
          break;
        }
        if (e is StateChangedEvent && e.state == LinkxState.fatal) {
          stderr.writeln('不可恢复错误');
          break;
        }
      }
    }
  } finally {
    client.close();
  }

  if (!ready) {
    stderr.writeln('未能进入 Ready');
    exitCode = 1;
    return;
  }
  if (page == null) {
    stderr.writeln('没有收到 HistoryPage');
    exitCode = 1;
    return;
  }

  final cardRecords = <HistoryRecordItem>[];
  for (final record in page.records) {
    final content = LinkxContent.decode(record.payload);
    if (content is CardContent) {
      cardRecords.add(record);
      final card = content.card;
      stdout.writeln('seq=${record.seq} sender=${record.sender} 卡片:');
      stdout.writeln('  标题: ${card.title}');
      stdout.writeln('  描述: ${card.desc}');
      stdout.writeln('  链接: ${card.url}');
      for (final a in card.actions) {
        stdout.writeln('  动作: ${a.text} -> ${a.url}');
      }
    }
  }

  if (cardRecords.isEmpty) {
    stderr.writeln('历史里没有卡片消息(共 ${page.records.length} 条)');
    exitCode = 1;
    return;
  }

  final card =
      (LinkxContent.decode(cardRecords.first.payload) as CardContent).card;
  final ok =
      card.title.isNotEmpty && card.actions.isNotEmpty && card.url.isNotEmpty;
  if (!ok) {
    stderr.writeln('卡片字段不完整');
    exitCode = 1;
    return;
  }
  stdout.writeln('P1.5 卡片链路通过:${cardRecords.length} 条卡片消息,标题/动作/链接完整');
}
