/// S4 / L11 冷读导出探针:对真实网关验证「建任务 → 轮询 → (无冷数据时)空结果」
/// 与「不存在的任务返回错误」。
///
/// 用法(先起 e2e 环境):
///   cd sdk/dart
///   LINKX_FFI_LIB=../rust/target/debug/liblinkx_ffi.dylib \
///   dart run tool/s4_export_probe.dart --insecure
///
/// 说明:探针不构造冷数据(那需要归档器 + 改库),所以走的是「冷区为空」的
/// 路径:建任务返回 READY + rows=0 + 无下载地址。下载与解析的完整逻辑由
/// test/export_test.dart 覆盖。
library;

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:linkx/linkx.dart';

void main(List<String> argv) async {
  var host = '127.0.0.1';
  var port = 8080;
  var insecure = false;
  var coldBase = 'http://127.0.0.1:9095';
  for (var i = 0; i < argv.length; i++) {
    switch (argv[i]) {
      case '--host':
        host = argv[++i];
      case '--port':
        port = int.parse(argv[++i]);
      case '--cold-base':
        coldBase = argv[++i];
      case '--insecure':
        insecure = true;
    }
  }

  final config = LinkxConfig(
    host: host,
    port: port,
    device: 's4-export-probe',
    tls: insecure
        ? const LinkxTlsConfig(webpkiRoots: false, insecureSkipVerify: true)
        : const LinkxTlsConfig(webpkiRoots: true),
  );
  final client = LinkxClient.connect(config);
  final pending = <LinkxReply>[];
  var failures = 0;
  void check(bool ok, String what) {
    if (ok) {
      stdout.writeln('  ✓ $what');
    } else {
      failures++;
      stderr.writeln('  ✗ $what');
    }
  }

  Future<T> waitFor<T extends LinkxReply>(bool Function(T) pred, String what,
      {Duration timeout = const Duration(seconds: 10)}) async {
    final deadline = DateTime.now().add(timeout);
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
      pending.add(r);
    }
    throw TimeoutException('等待 $what 超时');
  }

  final export = LinkxExport.forClient(
    client,
    coldBaseUrl: Uri.parse(coldBase),
    token: 'tk-alice',
  );

  try {
    await waitFor<NeedTokenReply>((_) => true, 'NeedToken');
    client.postRequest(const ProvideTokenRequest('tk-alice'));
    await waitFor<EventReply>(
      (r) =>
          r.event is StateChangedEvent &&
          (r.event as StateChangedEvent).state == LinkxState.ready,
      'Ready',
    );
    stdout.writeln('  ✓ alice Ready');

    // 用客户端协议建一个群(导出需要群成员权限)。每次用新 id,避免重跑撞上
    // 上一轮建的群(重复建群会回 ALREADY_EXISTS,不产生 ConvOpDone)。
    final conv = 'g:s4-export-${DateTime.now().millisecondsSinceEpoch}';
    client.postRequest(ConvOpRequest(_convOpCreate(conv, 'S4 导出')));
    final convReply = await waitFor<EventReply>(
      (r) => r.event is ConvOpDoneEvent || r.event is ErrorEvent,
      'create conv',
      timeout: const Duration(seconds: 5),
    );
    if (convReply.event is ErrorEvent) {
      final err = convReply.event as ErrorEvent;
      stdout.writeln('  · 建群返回错误 code=${err.code} msg=${err.msg}');
    } else {
      stdout.writeln('  ✓ 建群 $conv');
    }

    // ---- 1. 建导出任务(冷区为空:READY + rows=0)----
    final task = await export.create(conv: conv);
    check(task.taskId.isNotEmpty, '建任务返回 task_id=${task.taskId}');
    // 异步任务:刚建出来通常是 PENDING,由归档器消费后才变 READY。
    stdout.writeln('  · 任务初始状态=${task.status.name}');

    final ready = task.status == LinkxExportStatus.ready
        ? task
        : await export.waitReady(task.taskId);
    check(ready.status == LinkxExportStatus.ready, '轮询到 READY');
    check(ready.rows == 0, '冷区为空时 rows=0(实际 ${ready.rows})');
    check(ready.downloadPath.isEmpty, '无下载地址(冷区为空不产出文件)');

    // ---- 2. 再查一次任务(ExportGet 协议入口)----
    final again = await export.getTask(ready.taskId);
    check(
        again.taskId == ready.taskId && again.status == LinkxExportStatus.ready,
        'ExportGet 回查任务状态一致');

    // ---- 3. 不存在的任务 → 网关错误帧 → 抛异常 ----
    try {
      await export.getTask('task-does-not-exist');
      check(false, '不存在的任务应该抛 LinkxExportException');
    } on LinkxExportException catch (e) {
      check(e.statusCode != null || e.message.isNotEmpty,
          '不存在的任务被拒(${e.statusCode ?? e.message})');
    }

    // ---- 4. 下载:无下载地址的任务直接拒绝(本地校验)----
    try {
      await export.download(ready);
      check(false, '无下载地址的任务应该抛异常');
    } on LinkxExportException {
      check(true, '无下载地址的任务被本地拒绝');
    }
  } catch (err, stack) {
    failures++;
    stderr.writeln('FAILED: $err\n$stack');
  } finally {
    export.close();
    client.close();
  }

  if (failures > 0) {
    stderr.writeln('$failures 条断言失败');
    exitCode = 1;
  } else {
    stdout.writeln('S4 导出探针全部通过');
  }
}

/// 手写 `gateway.ConvOpRequest{ create = { conv, name } }`。
Uint8List _convOpCreate(String conv, String name) {
  final create = <int>[
    ..._stringField(1, conv),
    ..._stringField(2, name),
  ];
  final request = <int>[
    ..._bytesField(1, create), // ConvOpRequest.create = 1
  ];
  return Uint8List.fromList(request);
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

List<int> _stringField(int field, String s) =>
    _bytesField(field, Uint8List.fromList(utf8.encode(s)));

List<int> _bytesField(int field, List<int> body) =>
    [(field << 3) | 2, ..._varint(body.length), ...body];
