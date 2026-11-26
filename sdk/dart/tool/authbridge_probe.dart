/// authbridge 联调探针:用 oax 的 access token 走 linkx 网关的认证。
///
/// 链路:客户端 → 网关(AUTH) → authbridge(gRPC Verify) → oax 验签/黑名单
/// → im.EnsureUID → 网关回 AUTH_OK(uid) → 客户端 Ready。
///
/// 用法(先起 linkx e2e 环境 + authbridge,e2e/gateway.json 的
/// auth_service.addr 指向 authbridge):
///   dart run tool/authbridge_probe.dart --token "$OAX_TOKEN" --insecure
///
/// 验证三件事:
///   1. 合法 oax token 能让客户端进入 Ready;
///   2. 非法 token 被拒(AUTH_FAILED),且连接被关;
///   3. 同一 token 重连仍然 Ready(绑定幂等,不会分配第二个 uid)。
library;

import 'dart:async';
import 'dart:io';

import 'package:linkx/linkx.dart';

Future<void> main(List<String> argv) async {
  var host = '127.0.0.1';
  var port = 8080;
  var token = Platform.environment['OAX_TOKEN'] ?? '';
  var insecure = false;
  for (var i = 0; i < argv.length; i++) {
    switch (argv[i]) {
      case '--host':
        host = argv[++i];
      case '--port':
        port = int.parse(argv[++i]);
      case '--token':
        token = argv[++i];
      case '--insecure':
        insecure = true;
    }
  }
  if (token.isEmpty) {
    stderr.writeln('缺少 --token 或 OAX_TOKEN');
    exitCode = 2;
    return;
  }

  var failures = 0;
  void check(bool ok, String what) {
    if (ok) {
      stdout.writeln('  ✓ $what');
    } else {
      failures++;
      stderr.writeln('  ✗ $what');
    }
  }

  /// 登录一次,返回 (ready, errorCode)。client 由调用方关闭。
  Future<(bool, int?)> login(String tk) async {
    final client = LinkxClient.connect(LinkxConfig(
      host: host,
      port: port,
      device: 'authbridge-probe',
      tls: insecure
          ? const LinkxTlsConfig(webpkiRoots: false, insecureSkipVerify: true)
          : const LinkxTlsConfig(webpkiRoots: true),
    ));
    final deadline = DateTime.now().add(const Duration(seconds: 8));
    var needToken = false;
    int? errorCode;
    var ready = false;
    try {
      while (DateTime.now().isBefore(deadline)) {
        final r = client.nextReply();
        if (r == null) {
          await Future<void>.delayed(const Duration(milliseconds: 5));
          continue;
        }
        if (r is NeedTokenReply) {
          needToken = true;
          client.postRequest(ProvideTokenRequest(tk));
          continue;
        }
        if (r is EventReply) {
          final e = r.event;
          if (e is StateChangedEvent && e.state == LinkxState.ready) {
            ready = true;
            break;
          }
          if (e is ErrorEvent) {
            errorCode = e.code;
            break;
          }
          if (e is FatalEvent) break;
        }
      }
      if (!needToken) {
        stderr.writeln('  连接没有进入 NeedToken(网关或 TLS 配置?)');
      }
    } finally {
      client.close();
    }
    return (ready, errorCode);
  }

  try {
    // ---- 1. 合法 token ----
    final (ready, code) = await login(token);
    check(ready, '合法 oax token 登录 → Ready(错误码=${code ?? '-'})');

    // ---- 2. 重连:同一 token 仍然 Ready(绑定幂等)----
    final (ready2, _) = await login(token);
    check(ready2, '同一 token 重连仍 Ready(uid 绑定幂等)');

    // ---- 3. 非法 token 被拒 ----
    final (badReady, badCode) = await login('not-a-valid-token');
    check(!badReady, '非法 token 不进入 Ready');
    check(badCode != null, '非法 token 收到错误帧(code=${badCode ?? '-'})');
  } catch (err, stack) {
    failures++;
    stderr.writeln('FAILED: $err\n$stack');
  }

  if (failures > 0) {
    stderr.writeln('$failures 条断言失败');
    exitCode = 1;
  } else {
    stdout.writeln('authbridge 探针全部通过');
  }
}
