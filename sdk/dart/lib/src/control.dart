/// `linkx.sdk.v1` 控制协议的手写 Dart 编解码。
///
/// 与 `sdk/rust/crates/core/src/control.rs` 的字段编号严格一致。这里只覆盖
/// SDK 客户端当前用到的子集;未知字段/未知 Reply 分支会被跳过并保留原始
/// 字节,便于服务端/内核追加能力时旧客户端不崩。
library;

import 'dart:convert';
import 'dart:typed_data';

/// 会话状态,数值与 `linkx.sdk.v1.State` 一致。
enum LinkxState {
  unspecified(0),
  disconnected(1),
  connecting(2),
  authenticating(3),
  ready(4),
  kicked(5),
  fatal(6);

  const LinkxState(this.code);
  final int code;

  static LinkxState fromCode(int code) => LinkxState.values
      .firstWhere((s) => s.code == code, orElse: () => unspecified);
}

/// 定时器编号,数值与 `linkx.sdk.v1.TimerId` 一致。
enum LinkxTimer {
  unspecified(0),
  heartbeat(1),
  authDeadline(2),
  deadTimeout(3),
  reconnect(4);

  const LinkxTimer(this.code);
  final int code;

  static LinkxTimer fromCode(int code) => LinkxTimer.values
      .firstWhere((t) => t.code == code, orElse: () => unspecified);
}

/// 关闭原因,数值与 `linkx.sdk.v1.CloseReason` 一致。
enum LinkxCloseReason {
  unspecified(0),
  reconnect(1),
  kicked(2),
  lifecycle(3);

  const LinkxCloseReason(this.code);
  final int code;

  static LinkxCloseReason fromCode(int code) => LinkxCloseReason.values
      .firstWhere((r) => r.code == code, orElse: () => unspecified);
}

// ---------------------------------------------------------------------------
// Request(宿主 -> 内核)
// ---------------------------------------------------------------------------

sealed class LinkxRequest {
  const LinkxRequest();
  Uint8List encode();
}

class ConnectRequest extends LinkxRequest {
  const ConnectRequest({this.device = '', this.protoVersion = 1});
  final String device;
  final int protoVersion;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, device)
      ..uint(2, protoVersion);
    return (_Writer()..message(1, inner.take())).take();
  }
}

class ProvideTokenRequest extends LinkxRequest {
  const ProvideTokenRequest(this.token);
  final String token;

  @override
  Uint8List encode() =>
      (_Writer()..message(2, (_Writer()..string(1, token)).take())).take();
}

class SendRequest extends LinkxRequest {
  const SendRequest(
      {required this.conv, required this.cmid, required this.content});
  final String conv;
  final String cmid;
  final List<int> content;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, conv)
      ..string(2, cmid)
      ..bytes(3, content);
    return (_Writer()..message(3, inner.take())).take();
  }
}

class RevokeRequest extends LinkxRequest {
  const RevokeRequest(
      {required this.conv, required this.cmid, required this.targetSeq});
  final String conv;
  final String cmid;
  final int targetSeq;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, conv)
      ..string(2, cmid)
      ..uint(3, targetSeq);
    return (_Writer()..message(4, inner.take())).take();
  }
}

class SubscribeRequest extends LinkxRequest {
  const SubscribeRequest(this.conv);
  final String conv;

  @override
  Uint8List encode() =>
      (_Writer()..message(5, (_Writer()..string(1, conv)).take())).take();
}

class UnsubscribeRequest extends LinkxRequest {
  const UnsubscribeRequest(this.conv);
  final String conv;

  @override
  Uint8List encode() =>
      (_Writer()..message(6, (_Writer()..string(1, conv)).take())).take();
}

class NetworkChangedRequest extends LinkxRequest {
  const NetworkChangedRequest();

  @override
  Uint8List encode() => (_Writer()..message(8, const [])).take();
}

class ForegroundRequest extends LinkxRequest {
  const ForegroundRequest();

  @override
  Uint8List encode() => (_Writer()..message(9, const [])).take();
}

class BackgroundRequest extends LinkxRequest {
  const BackgroundRequest();

  @override
  Uint8List encode() => (_Writer()..message(10, const [])).take();
}

class SocketDataRequest extends LinkxRequest {
  const SocketDataRequest(this.bytes);
  final List<int> bytes;

  @override
  Uint8List encode() =>
      (_Writer()..message(11, (_Writer()..bytes(1, bytes)).take())).take();
}

class SocketClosedRequest extends LinkxRequest {
  const SocketClosedRequest(this.reason);
  final String reason;

  @override
  Uint8List encode() =>
      (_Writer()..message(12, (_Writer()..string(1, reason)).take())).take();
}

class TimerFiredRequest extends LinkxRequest {
  const TimerFiredRequest({required this.id, required this.generation});
  final int id;
  final int generation;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..uint(1, id)
      ..uint(2, generation);
    return (_Writer()..message(13, inner.take())).take();
  }
}

class CloseRequest extends LinkxRequest {
  const CloseRequest();

  @override
  Uint8List encode() => (_Writer()..message(15, const [])).take();
}

class ConnectedRequest extends LinkxRequest {
  const ConnectedRequest();

  @override
  Uint8List encode() => (_Writer()..message(16, const [])).take();
}

// ---------------------------------------------------------------------------
// 宿主主动查询/操作(2026-11-26 追加;字段编号与 Rust core 的 control.rs 一致)
// ---------------------------------------------------------------------------

/// 主动拉一段历史。direction: 1=BACKWARD, 2=FORWARD。
class HistoryRequest extends LinkxRequest {
  const HistoryRequest({
    required this.conv,
    this.direction = 1,
    this.seq = 0,
    this.limit = 50,
    required this.reqId,
  });
  final String conv;
  final int direction;
  final int seq;
  final int limit;
  final int reqId;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, conv)
      ..uint(2, direction)
      ..uint(3, seq)
      ..uint(4, limit)
      ..uint(5, reqId);
    return (_Writer()..message(17, inner.take())).take();
  }
}

/// 已读上报。
class MarkReadRequest extends LinkxRequest {
  const MarkReadRequest({required this.conv, required this.seq});
  final String conv;
  final int seq;

  @override
  Uint8List encode() => (_Writer()
        ..message(
            18,
            (_Writer()
                  ..string(1, conv)
                  ..uint(2, seq))
                .take()))
      .take();
}

/// 已读查询。uids 为空表示查自己。
class ReadQueryRequest extends LinkxRequest {
  const ReadQueryRequest({required this.conv, required this.uids});
  final String conv;
  final List<int> uids;

  @override
  Uint8List encode() {
    final inner = _Writer()..string(1, conv);
    if (uids.isNotEmpty) {
      final packed = _Writer();
      for (final uid in uids) {
        packed.varint(uid);
      }
      inner.message(2, packed.take());
    }
    return (_Writer()..message(19, inner.take())).take();
  }
}

/// 拉群会话列表。
class DialogsRequest extends LinkxRequest {
  const DialogsRequest();

  @override
  Uint8List encode() => (_Writer()..message(20, const [])).take();
}

/// 群管理操作。op 是 gateway ConvOpRequest 的原始字节(用 [LinkxConvOp] 构造)。
class ConvOpRequest extends LinkxRequest {
  const ConvOpRequest(this.op);
  final List<int> op;

  @override
  Uint8List encode() =>
      (_Writer()..message(21, (_Writer()..bytes(1, op)).take())).take();
}

/// 群管理操作的编码器。
///
/// 服务端的 ConvOpRequest 是 oneof:create=1 / add=2 / remove=3 / dissolve=4 /
/// update_info=8。这里只负责把一次操作编成字节,业务语义(谁能操作)由服务端判。
abstract final class LinkxConvOp {
  /// 建群。conv_id 由客户端生成(uuid 形态,不能以 "p:" 开头 —— 那是单聊约定)。
  static List<int> create({required String conv, String name = ''}) {
    final op = _Writer()
      ..string(1, conv)
      ..string(2, name);
    return (_Writer()..message(1, op.take())).take();
  }

  /// 加人(操作者需管理员/群主;目标已在群里时服务端幂等)。
  static List<int> add({required String conv, required int uid}) {
    final op = _Writer()
      ..string(1, conv)
      ..uint(2, uid);
    return (_Writer()..message(2, op.take())).take();
  }

  /// 踢人;uid == 自己即退群(客户端提供 [leave] 更直观)。
  static List<int> remove({required String conv, required int uid}) {
    final op = _Writer()
      ..string(1, conv)
      ..uint(2, uid);
    return (_Writer()..message(3, op.take())).take();
  }

  /// 退群。群主不能退群(先转让或解散)。
  static List<int> leave({required String conv, required int selfUid}) =>
      remove(conv: conv, uid: selfUid);

  /// 转让群主(群主专用)。uid 必须是群成员且不是自己。
  ///
  /// 与「群主不能退群」配套:群主要走人,只能先转让或解散。
  static List<int> transferOwner({required String conv, required int uid}) {
    final op = _Writer()
      ..string(1, conv)
      ..uint(2, uid);
    return (_Writer()..message(5, op.take())).take();
  }

  /// 解散群(群主)。
  static List<int> dissolve({required String conv}) {
    final op = _Writer()..string(1, conv);
    return (_Writer()..message(4, op.take())).take();
  }

  /// 改群名/头像/公告。只写传了的字段:空串是合法值(清空公告),
  /// 不能把「没传」当成「清空」。
  ///
  /// 空串必须显式写出(proto3 optional 的 presence):_Writer.string 会
  /// 省略空串,这里改用 message 直接写字段。
  static List<int> updateInfo({
    required String conv,
    String? name,
    String? avatar,
    String? announcement,
  }) {
    final op = _Writer()..string(1, conv);
    void optionalString(int field, String? value) {
      if (value == null) return;
      op.message(field, utf8.encode(value));
    }

    optionalString(2, name);
    optionalString(3, avatar);
    optionalString(4, announcement);
    return (_Writer()..message(8, op.take())).take();
  }
}

/// 冷数据导出:建任务。
class ExportCreateRequest extends LinkxRequest {
  const ExportCreateRequest({
    required this.conv,
    this.direction = 1,
    this.seq = 0,
    this.limit = 500,
    required this.reqId,
  });
  final String conv;
  final int direction;
  final int seq;
  final int limit;
  final int reqId;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, conv)
      ..uint(2, direction)
      ..uint(3, seq)
      ..uint(4, limit)
      ..uint(5, reqId);
    return (_Writer()..message(22, inner.take())).take();
  }
}

/// 冷数据导出:轮询任务状态 / 重签下载令牌。
class ExportGetRequest extends LinkxRequest {
  const ExportGetRequest({
    required this.taskId,
    this.refresh = false,
    required this.reqId,
  });
  final String taskId;

  /// true 时若任务已就绪且下载令牌过期,服务端重签一个。
  final bool refresh;
  final int reqId;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, taskId)
      ..uint(2, refresh ? 1 : 0)
      ..uint(3, reqId);
    return (_Writer()..message(29, inner.take())).take();
  }
}

/// 启动时回灌同步状态的一条会话游标。
class ConvCursor {
  const ConvCursor(
      {required this.conv, required this.lastSeq, required this.maxSeq});
  final String conv;
  final int lastSeq;
  final int maxSeq;
}

/// 回灌的一条墓碑。
class SyncTombstone {
  const SyncTombstone(
      {required this.conv, required this.targetSeq, required this.revokeSeq});
  final String conv;
  final int targetSeq;
  final int revokeSeq;
}

/// 回灌的一条待发送消息。
class PendingSendState {
  const PendingSendState(
      {required this.cmid, required this.conv, required this.content});
  final String cmid;
  final String conv;
  final List<int> content;
}

/// 回灌同步状态。必须在 [ConnectRequest] 之前提交一次。
class SyncStateLoadedRequest extends LinkxRequest {
  const SyncStateLoadedRequest({
    this.cursors = const [],
    this.tombstones = const [],
    this.pending = const [],
  });
  final List<ConvCursor> cursors;
  final List<SyncTombstone> tombstones;
  final List<PendingSendState> pending;

  @override
  Uint8List encode() {
    final inner = _Writer();
    for (final c in cursors) {
      inner.message(
          1,
          (_Writer()
                ..string(1, c.conv)
                ..uint(2, c.lastSeq)
                ..uint(3, c.maxSeq))
              .take());
    }
    for (final t in tombstones) {
      inner.message(
          2,
          (_Writer()
                ..string(1, t.conv)
                ..uint(2, t.targetSeq)
                ..uint(3, t.revokeSeq))
              .take());
    }
    for (final p in pending) {
      inner.message(
          3,
          (_Writer()
                ..string(1, p.cmid)
                ..string(2, p.conv)
                ..bytes(3, p.content))
              .take());
    }
    return (_Writer()..message(23, inner.take())).take();
  }
}

/// 拉群成员列表。
class MembersRequest extends LinkxRequest {
  const MembersRequest(
      {required this.conv, this.includeLeft = false, required this.reqId});
  final String conv;
  final bool includeLeft;
  final int reqId;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, conv)
      ..uint(2, includeLeft ? 1 : 0)
      ..uint(3, reqId);
    return (_Writer()..message(24, inner.take())).take();
  }
}

/// 本地消息查询(由 native 壳的本地库直接回答,不经过内核)。
class QueryMessagesRequest extends LinkxRequest {
  const QueryMessagesRequest({
    this.conv = '',
    this.beforeSeq = 0,
    this.beforeTs = 0,
    this.tsFrom = 0,
    this.tsTo = 0,
    this.sender = 0,
    this.kind = '',
    this.query = '',
    this.limit = 50,
    required this.reqId,
  });

  /// 空 = 跨会话。
  final String conv;

  /// conv 内分页:取 seq < beforeSeq;0 = 从最新开始。
  final int beforeSeq;

  /// 跨会话分页:取 ts < beforeTs(毫秒);0 = 从最新开始。
  final int beforeTs;
  final int tsFrom;
  final int tsTo;
  final int sender;
  final String kind;

  /// 子串搜索;空 = 不搜索。
  final String query;
  final int limit;
  final int reqId;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..string(1, conv)
      ..uint(2, beforeSeq)
      ..uint(3, beforeTs)
      ..uint(4, tsFrom)
      ..uint(5, tsTo)
      ..uint(6, sender)
      ..string(7, kind)
      ..string(8, query)
      ..uint(9, limit)
      ..uint(10, reqId);
    return (_Writer()..message(26, inner.take())).take();
  }
}

/// 本地库统计。
class LocalStatsRequest extends LinkxRequest {
  const LocalStatsRequest({required this.reqId});
  final int reqId;

  @override
  Uint8List encode() =>
      (_Writer()..message(27, (_Writer()..uint(1, reqId)).take())).take();
}

/// 本地库清理。scope:1=全部消息 2=指定会话 3=指定时间之前。
class ClearLocalRequest extends LinkxRequest {
  const ClearLocalRequest({
    required this.scope,
    this.conv = '',
    this.beforeTs = 0,
    required this.reqId,
  });
  final int scope;
  final String conv;
  final int beforeTs;
  final int reqId;

  @override
  Uint8List encode() {
    final inner = _Writer()
      ..uint(1, scope)
      ..string(2, conv)
      ..uint(3, beforeTs)
      ..uint(4, reqId);
    return (_Writer()..message(28, inner.take())).take();
  }
}

/// 批量取用户资料。
class ProfilesRequest extends LinkxRequest {
  const ProfilesRequest({required this.uids, required this.reqId});
  final List<int> uids;
  final int reqId;

  @override
  Uint8List encode() {
    final inner = _Writer();
    if (uids.isNotEmpty) {
      final packed = _Writer();
      for (final uid in uids) {
        packed.varint(uid);
      }
      inner.message(1, packed.take());
    }
    inner.uint(2, reqId);
    return (_Writer()..message(25, inner.take())).take();
  }
}

// ---------------------------------------------------------------------------
// Reply(内核 -> 宿主)
// ---------------------------------------------------------------------------

sealed class LinkxReply {
  const LinkxReply();
}

class FrameReply extends LinkxReply {
  const FrameReply(this.bytes);
  final Uint8List bytes;
}

class OpenSocketReply extends LinkxReply {
  const OpenSocketReply();
}

class CloseSocketReply extends LinkxReply {
  const CloseSocketReply(this.reason);
  final LinkxCloseReason reason;
}

class ScheduleTimerReply extends LinkxReply {
  const ScheduleTimerReply(
      {required this.id, required this.generation, required this.afterMs});
  final LinkxTimer id;
  final int generation;
  final int afterMs;
}

class CancelTimerReply extends LinkxReply {
  const CancelTimerReply({required this.id, required this.generation});
  final LinkxTimer id;
  final int generation;
}

class NeedTokenReply extends LinkxReply {
  const NeedTokenReply();
}

class EventReply extends LinkxReply {
  const EventReply(this.event);
  final LinkxEvent event;
}

class StoreCmdReply extends LinkxReply {
  const StoreCmdReply(
      {required this.id, required this.commandField, required this.payload});
  final int id;

  /// StoreCmd oneof 的字段号(1=PersistCursor,2=PersistTombstone,...)。
  final int commandField;
  final Uint8List payload;
}

class UnknownReply extends LinkxReply {
  const UnknownReply(this.field, this.payload);
  final int field;
  final Uint8List payload;
}

// ---------------------------------------------------------------------------
// Event
// ---------------------------------------------------------------------------

sealed class LinkxEvent {
  const LinkxEvent();
}

class StateChangedEvent extends LinkxEvent {
  const StateChangedEvent(this.state);
  final LinkxState state;
}

class DeliveredEvent extends LinkxEvent {
  const DeliveredEvent({
    required this.conv,
    required this.seq,
    required this.ts,
    required this.sender,
    required this.kind,
    required this.cmid,
    required this.payload,
  });

  final String conv;
  final int seq;
  final int ts;
  final int sender;

  /// `linkx.gateway.v1.Push.kind`:空串=普通消息,`conv_event`/`revoke`/...
  final String kind;
  final String cmid;

  /// 业务 protobuf 字节。普通消息是 `linkx.msg.v1.Content`。
  final Uint8List payload;
}

class CursorEvent extends LinkxEvent {
  const CursorEvent(
      {required this.conv, required this.lastSeq, required this.maxSeq});
  final String conv;
  final int lastSeq;
  final int maxSeq;
}

class RevokedEvent extends LinkxEvent {
  const RevokedEvent(
      {required this.conv, required this.targetSeq, required this.revokeSeq});
  final String conv;
  final int targetSeq;
  final int revokeSeq;
}

class SendAckedEvent extends LinkxEvent {
  const SendAckedEvent(
      {required this.cmid, required this.seq, required this.dup});
  final String cmid;
  final int seq;
  final bool dup;
}

class SendFailedEvent extends LinkxEvent {
  const SendFailedEvent({required this.cmid, required this.retryable});
  final String cmid;
  final bool retryable;
}

class ErrorEvent extends LinkxEvent {
  const ErrorEvent({required this.code, required this.msg});
  final int code;
  final String msg;
}

class KickedEvent extends LinkxEvent {
  const KickedEvent(this.reason);
  final String reason;
}

class FatalEvent extends LinkxEvent {
  const FatalEvent(this.reason);
  final String reason;
}

class HistoryRequestedEvent extends LinkxEvent {
  const HistoryRequestedEvent({required this.conv, required this.fromSeq});
  final String conv;
  final int fromSeq;
}

// ---------------------------------------------------------------------------
// 主动查询/操作的结果(2026-11-26 追加)
// ---------------------------------------------------------------------------

/// 历史页里的一条记录。
class HistoryRecordItem {
  const HistoryRecordItem({
    required this.seq,
    required this.ts,
    required this.sender,
    required this.kind,
    required this.cmid,
    required this.payload,
  });
  final int seq;
  final int ts;
  final int sender;
  final String kind;
  final String cmid;
  final Uint8List payload;
}

class HistoryPageEvent extends LinkxEvent {
  const HistoryPageEvent({
    required this.reqId,
    required this.conv,
    required this.records,
    required this.hasMore,
    required this.older,
  });
  final int reqId;
  final String conv;
  final List<HistoryRecordItem> records;
  final bool hasMore;

  /// 0=没有更早,1=更早在对象存储(需要导出),2=已过期。
  final int older;
}

class ReadAckedEvent extends LinkxEvent {
  const ReadAckedEvent({required this.conv, required this.lastSeq});
  final String conv;
  final int lastSeq;
}

class ReadStateItem {
  const ReadStateItem({required this.uid, required this.lastSeq});
  final int uid;
  final int lastSeq;
}

class ReadQueryResultEvent extends LinkxEvent {
  const ReadQueryResultEvent({required this.reads});
  final List<ReadStateItem> reads;
}

/// 会话列表的一行(群)。单聊不落库,不会出现在这里。
class DialogItem {
  const DialogItem({
    required this.conv,
    required this.lastSeq,
    required this.lastReadSeq,
    required this.unread,
    required this.name,
    required this.avatar,
    required this.memberCount,
    required this.ownerUid,
  });
  final String conv;
  final int lastSeq;
  final int lastReadSeq;
  final int unread;
  final String name;
  final String avatar;
  final int memberCount;
  final int ownerUid;
}

class DialogsPageEvent extends LinkxEvent {
  const DialogsPageEvent({required this.dialogs});
  final List<DialogItem> dialogs;
}

class ConvOpDoneEvent extends LinkxEvent {
  const ConvOpDoneEvent({
    required this.reqId,
    required this.ok,
    required this.code,
    required this.msg,
  });
  final int reqId;
  final bool ok;
  final int code;
  final String msg;
}

class ExportResultEvent extends LinkxEvent {
  const ExportResultEvent(
      {required this.reqId, required this.ok, required this.payload});
  final int reqId;
  final bool ok;
  final Uint8List payload;
}

/// 单聊对方已读(push kind="read")。不占 seq,不进消息流。
class ReadReceiptEvent extends LinkxEvent {
  const ReadReceiptEvent({
    required this.conv,
    required this.readerUid,
    required this.lastSeq,
    required this.ts,
  });
  final String conv;

  /// 读到的人(不是收通知的人)。
  final int readerUid;

  /// 对方读到的位置。
  final int lastSeq;

  /// 服务端发出回执的时刻(毫秒),用于"已读于 xx"。
  final int ts;
}

class ConvMemberItem {
  const ConvMemberItem({
    required this.uid,
    required this.role,
    required this.state,
    required this.mutedUntil,
    required this.joinedMs,
  });
  final int uid;
  final int role;
  final int state;
  final int mutedUntil;
  final int joinedMs;
}

class ConvInfoItem {
  const ConvInfoItem({
    required this.conv,
    required this.name,
    required this.avatar,
    required this.announcement,
    required this.ownerUid,
    required this.memberCount,
    required this.createdMs,
  });
  final String conv;
  final String name;
  final String avatar;
  final String announcement;
  final int ownerUid;
  final int memberCount;
  final int createdMs;
}

class MembersPageEvent extends LinkxEvent {
  const MembersPageEvent(
      {required this.reqId, required this.members, this.info});
  final int reqId;
  final List<ConvMemberItem> members;
  final ConvInfoItem? info;
}

class ProfileItem {
  const ProfileItem({
    required this.uid,
    required this.name,
    required this.avatar,
    required this.updatedMs,
  });
  final int uid;
  final String name;
  final String avatar;
  final int updatedMs;
}

class ProfilesPageEvent extends LinkxEvent {
  const ProfilesPageEvent({required this.reqId, required this.profiles});
  final int reqId;
  final List<ProfileItem> profiles;
}

/// 本地库里的一条消息。
class StoredMessageItem {
  const StoredMessageItem({
    required this.conv,
    required this.seq,
    required this.ts,
    required this.sender,
    required this.kind,
    required this.cmid,
    required this.payload,
  });
  final String conv;
  final int seq;
  final int ts;
  final int sender;
  final String kind;
  final String cmid;
  final Uint8List payload;
}

class MessageQueryPageEvent extends LinkxEvent {
  const MessageQueryPageEvent({
    required this.reqId,
    required this.records,
    required this.hasMore,
    required this.nextBeforeSeq,
    required this.nextBeforeTs,
  });
  final int reqId;
  final List<StoredMessageItem> records;
  final bool hasMore;

  /// 下一次 conv 内分页的锚点;0 = 没有更多。
  final int nextBeforeSeq;

  /// 下一次跨会话分页的锚点。
  final int nextBeforeTs;
}

class LocalStatsResultEvent extends LinkxEvent {
  const LocalStatsResultEvent({
    required this.reqId,
    required this.msgCount,
    required this.convCount,
    required this.pendingCount,
    required this.dbBytes,
  });
  final int reqId;
  final int msgCount;
  final int convCount;
  final int pendingCount;
  final int dbBytes;
}

class ClearedResultEvent extends LinkxEvent {
  const ClearedResultEvent({required this.reqId, required this.deleted});
  final int reqId;
  final int deleted;
}

StoredMessageItem _decodeStoredMessage(Uint8List bytes) => StoredMessageItem(
      conv: _messageString(bytes, 1),
      seq: _messageUint(bytes, 2),
      ts: _messageUint(bytes, 3),
      sender: _messageUint(bytes, 4),
      kind: _messageString(bytes, 5),
      cmid: _messageString(bytes, 6),
      payload: _messageBytes(bytes, 7),
    );

HistoryRecordItem _decodeHistoryRecord(Uint8List bytes) => HistoryRecordItem(
      seq: _messageUint(bytes, 1),
      ts: _messageUint(bytes, 2),
      sender: _messageUint(bytes, 3),
      kind: _messageString(bytes, 4),
      cmid: _messageString(bytes, 5),
      payload: _messageBytes(bytes, 6),
    );

DialogItem _decodeDialog(Uint8List bytes) => DialogItem(
      conv: _messageString(bytes, 1),
      lastSeq: _messageUint(bytes, 2),
      lastReadSeq: _messageUint(bytes, 3),
      unread: _messageUint(bytes, 4).toSigned(32),
      name: _messageString(bytes, 5),
      avatar: _messageString(bytes, 6),
      memberCount: _messageUint(bytes, 7).toSigned(32),
      ownerUid: _messageUint(bytes, 8),
    );

ConvMemberItem _decodeMember(Uint8List bytes) => ConvMemberItem(
      uid: _messageUint(bytes, 1),
      role: _messageUint(bytes, 2).toSigned(32),
      state: _messageUint(bytes, 3).toSigned(32),
      mutedUntil: _messageUint(bytes, 4),
      joinedMs: _messageUint(bytes, 5),
    );

ConvInfoItem _decodeConvInfo(Uint8List bytes) => ConvInfoItem(
      conv: _messageString(bytes, 1),
      name: _messageString(bytes, 2),
      avatar: _messageString(bytes, 3),
      announcement: _messageString(bytes, 4),
      ownerUid: _messageUint(bytes, 5),
      memberCount: _messageUint(bytes, 6).toSigned(32),
      createdMs: _messageUint(bytes, 7),
    );

ProfileItem _decodeProfile(Uint8List bytes) => ProfileItem(
      uid: _messageUint(bytes, 1),
      name: _messageString(bytes, 2),
      avatar: _messageString(bytes, 3),
      updatedMs: _messageUint(bytes, 4),
    );

class UnknownEvent extends LinkxEvent {
  const UnknownEvent(this.field, this.payload);
  final int field;
  final Uint8List payload;
}

// ---------------------------------------------------------------------------
// 业务 Content 的编解码
//
// 手写而不是 protoc 生成:与内核控制协议同一套理由(离线/体积/无构建期依赖)。
// 只覆盖一张消息里"客户端要渲染"的字段;服务端新增的字段一律忽略。
// ---------------------------------------------------------------------------

/// 卡片按钮。url 为空表示"暂不支持的按钮形态",渲染时禁用。
class LinkxCardAction {
  const LinkxCardAction({
    required this.text,
    this.url = '',
    this.action = '',
    this.payload,
  });
  final String text;
  final String url;

  /// 动作标识(如 "approve"/"reject")。非空时客户端应把点击回调给业务系统,
  /// 而不是打开 [url]。
  final String action;

  /// 动作附加参数(业务不透明字节)。
  final Uint8List? payload;
}

/// 交互卡片(linkx.msg.v1.Card 的客户端关切字段)。
class LinkxCard {
  const LinkxCard({
    this.title = '',
    this.desc = '',
    this.url = '',
    this.thumbUrl = '',
    this.actions = const [],
    this.schema = '',
    this.payload,
    this.cardId = '',
  });
  final String title;
  final String desc;
  final String url;
  final String thumbUrl;
  final List<LinkxCardAction> actions;

  /// 业务形态标识(如 "oa.approval.v1");空 = 纯展示卡片。
  final String schema;

  /// 业务不透明参数(约定 JSON)。
  final Uint8List? payload;

  /// 业务卡片 id(回写状态时定位)。
  final String cardId;
}

/// 卡片处理状态(linkx.msg.v1.CardState)。
enum LinkxCardState {
  unspecified,
  pending,
  approved,
  rejected,
  claimedByOther,
  invalidated,
}

/// 卡片状态更新记录(kind="card_update" 的消息体)。
///
/// 它是一条**追加记录**,不修改原卡片消息:客户端按 targetSeq 找到卡片,
/// revision 更大才应用。离线重连拉历史时同样适用。
class LinkxCardUpdate {
  const LinkxCardUpdate({
    required this.targetSeq,
    required this.cardId,
    required this.revision,
    required this.state,
    this.payload,
    this.updatedBy = 0,
    this.updatedAtMs = 0,
  });

  final int targetSeq;
  final String cardId;
  final int revision;
  final LinkxCardState state;
  final Uint8List? payload;
  final int updatedBy;
  final int updatedAtMs;
}

/// 解码 kind="card_update" 的消息正文。
///
/// 只有服务端会写这种记录(业务系统调 IngressService.UpdateCardState),
/// 客户端只读。
LinkxCardUpdate decodeCardUpdate(List<int> bytes) {
  final r = _Reader(bytes);
  var targetSeq = 0;
  var cardId = '';
  var revision = 0;
  var state = 0;
  Uint8List? payload;
  var updatedBy = 0;
  var updatedAtMs = 0;
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    switch (field) {
      case 1:
        targetSeq = r.varint();
      case 2:
        cardId = utf8.decode(r.bytes(), allowMalformed: true);
      case 3:
        revision = r.varint();
      case 4:
        state = r.varint();
      case 5:
        payload = r.bytes();
      case 6:
        updatedBy = r.varint();
      case 7:
        updatedAtMs = r.varint();
      default:
        r.skip(wire);
    }
  }
  return LinkxCardUpdate(
    targetSeq: targetSeq,
    cardId: cardId,
    revision: revision,
    state: LinkxCardState.values.firstWhere(
      (v) =>
          v.index ==
          (state >= 0 && state < LinkxCardState.values.length ? state : 0),
      orElse: () => LinkxCardState.unspecified,
    ),
    payload: payload,
    updatedBy: updatedBy,
    updatedAtMs: updatedAtMs,
  );
}

/// 会话事件类型(linkx.conv.v1.ConvEventType)。
enum LinkxConvEventType {
  unspecified,
  dissolved,
  memberJoined,
  memberLeft,
  memberKicked,
  memberMuted,
  memberUnmuted,
  memberRoleChanged,
  ownerTransferred,
}

/// 会话事件(kind="conv_event" 的消息体)。
///
/// 服务端用它在状态变化时通知所有成员:有人入群/退群/被踢、群名改了、
/// 群解散。客户端据此刷新会话列表,**并把「被拉进的新群」自动订阅上**
/// —— 内核只交付已订阅会话的消息,不订阅就永远收不到群消息。
class LinkxConvEvent {
  const LinkxConvEvent({
    required this.type,
    required this.convId,
    required this.actorUid,
    required this.targetUid,
    required this.atMs,
    this.untilMs = 0,
    this.reason = '',
    this.role = 0,
  });
  final LinkxConvEventType type;
  final String convId;
  final int actorUid;
  final int targetUid;
  final int atMs;
  final int untilMs;
  final String reason;
  final int role;
}

/// 解码 kind="conv_event" 的消息正文。
LinkxConvEvent decodeConvEvent(List<int> bytes) {
  final r = _Reader(bytes);
  var type = 0;
  var convId = '';
  var actorUid = 0;
  var targetUid = 0;
  var atMs = 0;
  var untilMs = 0;
  var reason = '';
  var role = 0;
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    switch (field) {
      case 1:
        type = r.varint();
      case 2:
        convId = utf8.decode(r.bytes(), allowMalformed: true);
      case 3:
        actorUid = r.varint();
      case 4:
        targetUid = r.varint();
      case 5:
        atMs = r.varint();
      case 6:
        untilMs = r.varint();
      case 7:
        reason = utf8.decode(r.bytes(), allowMalformed: true);
      case 8:
        role = r.varint();
      default:
        r.skip(wire);
    }
  }
  final typeEnum = (type >= 0 && type < LinkxConvEventType.values.length)
      ? LinkxConvEventType.values[type]
      : LinkxConvEventType.unspecified;
  return LinkxConvEvent(
    type: typeEnum,
    convId: convId,
    actorUid: actorUid,
    targetUid: targetUid,
    atMs: atMs,
    untilMs: untilMs,
    reason: reason,
    role: role,
  );
}

/// 解码后的一条消息正文。
sealed class LinkxContentData {
  const LinkxContentData();
}

class TextContent extends LinkxContentData {
  const TextContent(this.text, {this.mentions = const []});
  final String text;
  final List<int> mentions;
}

class ImageContent extends LinkxContentData {
  const ImageContent({
    required this.url,
    this.thumbUrl = '',
    this.width = 0,
    this.height = 0,
    this.size = 0,
  });
  final String url;
  final String thumbUrl;
  final int width;
  final int height;
  final int size;
}

class FileContent extends LinkxContentData {
  const FileContent({
    required this.url,
    this.name = '',
    this.mime = '',
    this.size = 0,
  });
  final String url;
  final String name;
  final String mime;
  final int size;
}

class VideoContent extends LinkxContentData {
  const VideoContent({
    required this.url,
    this.thumbUrl = '',
    this.durationMs = 0,
    this.width = 0,
    this.height = 0,
    this.size = 0,
  });
  final String url;
  final String thumbUrl;
  final int durationMs;
  final int width;
  final int height;
  final int size;
}

class CardContent extends LinkxContentData {
  const CardContent(this.card);
  final LinkxCard card;
}

/// 当前版本不支持的类型。渲染成"当前版本不支持",不崩溃、不显示空白。
class UnknownContent extends LinkxContentData {
  const UnknownContent(this.field, this.payload);
  final int field;
  final Uint8List payload;
}

extension LinkxMention on LinkxContentData {
  /// 这条消息是否 @ 了 [uid]。
  ///
  /// 纯客户端概念:服务端只存 mention 列表,不判定"免打扰也要强提醒" ——
  /// 那取决于每个用户本地的免打扰设置,是客户端策略。
  bool mentions(int uid) {
    final self = this;
    return self is TextContent && self.mentions.contains(uid);
  }
}

abstract final class LinkxContent {
  /// 把 UTF-8 文本包成 `linkx.msg.v1.Content{text:{text}}`。
  static Uint8List text(String text, {List<int> mentions = const []}) {
    final body = _Writer()..string(1, text);
    if (mentions.isNotEmpty) {
      final packed = _Writer();
      for (final uid in mentions) {
        packed.varint(uid);
      }
      body.message(2, packed.take());
    }
    return (_Writer()..message(1, body.take())).take();
  }

  /// 图片消息。url 由媒体服务签发,IM 只当字符串存。
  static Uint8List image({
    required String url,
    String thumbUrl = '',
    int width = 0,
    int height = 0,
    int size = 0,
  }) {
    final body = _Writer()
      ..string(1, url)
      ..string(2, thumbUrl)
      ..uint(3, width)
      ..uint(4, height)
      ..uint(5, size);
    return (_Writer()..message(2, body.take())).take();
  }

  /// 视频消息。
  static Uint8List video({
    required String url,
    String thumbUrl = '',
    int durationMs = 0,
    int width = 0,
    int height = 0,
    int size = 0,
  }) {
    final body = _Writer()
      ..string(1, url)
      ..string(2, thumbUrl)
      ..uint(3, durationMs)
      ..uint(4, width)
      ..uint(5, height)
      ..uint(6, size);
    return (_Writer()..message(5, body.take())).take();
  }

  /// 文件消息。
  static Uint8List file({
    required String url,
    String name = '',
    String mime = '',
    int size = 0,
  }) {
    final body = _Writer()
      ..string(1, url)
      ..string(2, name)
      ..string(3, mime)
      ..uint(4, size);
    return (_Writer()..message(3, body.take())).take();
  }

  /// 交互卡片。
  static Uint8List card(LinkxCard card) {
    final body = _Writer()
      ..string(1, card.title)
      ..string(2, card.desc)
      ..string(3, card.url)
      ..string(4, card.thumbUrl);
    for (final action in card.actions) {
      final w = _Writer()
        ..string(1, action.text)
        ..string(2, action.url);
      if (action.action.isNotEmpty) w.string(3, action.action);
      if (action.payload != null) w.bytes(4, action.payload!);
      body.message(5, w.take());
    }
    if (card.schema.isNotEmpty) body.string(6, card.schema);
    if (card.payload != null) body.bytes(7, card.payload!);
    if (card.cardId.isNotEmpty) body.string(8, card.cardId);
    return (_Writer()..message(7, body.take())).take();
  }

  /// 从 `linkx.msg.v1.Content` 字节里取文本;非文本类型返回 null。
  ///
  /// 保留这个方法是为了兼容既有调用方;新代码用 [decode]。
  static String? tryDecodeText(List<int> payload) {
    final decoded = decode(payload);
    return decoded is TextContent ? decoded.text : null;
  }

  /// 解码一条 Content。未知分支返回 [UnknownContent]。
  static LinkxContentData decode(List<int> payload) {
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
      switch (field) {
        case 1:
          final text = TextContent(
            _messageString(body, 1),
            mentions: _packedUints(body, 2),
          );
          return text;
        case 2:
          return ImageContent(
            url: _messageString(body, 1),
            thumbUrl: _messageString(body, 2),
            width: _messageUint(body, 3).toSigned(32),
            height: _messageUint(body, 4).toSigned(32),
            size: _messageUint(body, 5),
          );
        case 3:
          return FileContent(
            url: _messageString(body, 1),
            name: _messageString(body, 2),
            mime: _messageString(body, 3),
            size: _messageUint(body, 4),
          );
        case 5:
          return VideoContent(
            url: _messageString(body, 1),
            thumbUrl: _messageString(body, 2),
            durationMs: _messageUint(body, 3).toSigned(32),
            width: _messageUint(body, 4).toSigned(32),
            height: _messageUint(body, 5).toSigned(32),
            size: _messageUint(body, 6),
          );
        case 7:
          return CardContent(
            LinkxCard(
              title: _messageString(body, 1),
              desc: _messageString(body, 2),
              url: _messageString(body, 3),
              thumbUrl: _messageString(body, 4),
              actions: _messages(body, 5)
                  .map((b) => LinkxCardAction(
                        text: _messageString(b, 1),
                        url: _messageString(b, 2),
                        action: _messageString(b, 3),
                        payload: _optionalBytes(b, 4),
                      ))
                  .toList(growable: false),
              schema: _messageString(body, 6),
              payload: _optionalBytes(body, 7),
              cardId: _messageString(body, 8),
            ),
          );
        default:
          return UnknownContent(field, body);
      }
    }
    return UnknownContent(0, Uint8List.fromList(payload));
  }
}

/// 解码 repeated 的 packed varint。
List<int> _packedUints(List<int> message, int wantField) {
  final bytes = _messageBytes(message, wantField);
  if (bytes.isEmpty) return const [];
  final r = _Reader(bytes);
  final out = <int>[];
  while (!r.done) {
    out.add(r.varint());
  }
  return out;
}

// ---------------------------------------------------------------------------
// 解码入口
// ---------------------------------------------------------------------------

abstract final class LinkxControl {
  /// 解码一条 `linkx.sdk.v1.Reply`。不认识的字段会被跳过。
  static LinkxReply decodeReply(Uint8List bytes) {
    final r = _Reader(bytes);
    while (!r.done) {
      final key = r.varint();
      final field = key >> 3;
      final wire = key & 7;
      if (wire != 2) {
        r.skip(wire);
        continue;
      }
      final inner = r.bytes();
      switch (field) {
        case 1:
          return FrameReply(_messageBytes(inner, 1));
        case 2:
          return const OpenSocketReply();
        case 3:
          return CloseSocketReply(
              LinkxCloseReason.fromCode(_messageUint(inner, 1)));
        case 4:
          return ScheduleTimerReply(
            id: LinkxTimer.fromCode(_messageUint(inner, 1)),
            generation: _messageUint(inner, 2),
            afterMs: _messageUint(inner, 3),
          );
        case 5:
          return CancelTimerReply(
            id: LinkxTimer.fromCode(_messageUint(inner, 1)),
            generation: _messageUint(inner, 2),
          );
        case 6:
          return const NeedTokenReply();
        case 7:
          return EventReply(_decodeEvent(inner));
        case 8:
          return _decodeStoreCmd(inner);
        default:
          return UnknownReply(field, inner);
      }
    }
    return UnknownReply(0, bytes);
  }
}

LinkxEvent _decodeEvent(Uint8List bytes) {
  final r = _Reader(bytes);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (wire != 2) {
      r.skip(wire);
      continue;
    }
    final inner = r.bytes();
    switch (field) {
      case 1:
        return StateChangedEvent(LinkxState.fromCode(_messageUint(inner, 1)));
      case 3:
        return DeliveredEvent(
          conv: _messageString(inner, 1),
          seq: _messageUint(inner, 2),
          ts: _messageUint(inner, 3),
          sender: _messageUint(inner, 4),
          kind: _messageString(inner, 5),
          cmid: _messageString(inner, 6),
          payload: _messageBytes(inner, 7),
        );
      case 4:
        return CursorEvent(
          conv: _messageString(inner, 1),
          lastSeq: _messageUint(inner, 2),
          maxSeq: _messageUint(inner, 3),
        );
      case 5:
        return RevokedEvent(
          conv: _messageString(inner, 1),
          targetSeq: _messageUint(inner, 2),
          revokeSeq: _messageUint(inner, 3),
        );
      case 6:
        return SendAckedEvent(
          cmid: _messageString(inner, 1),
          seq: _messageUint(inner, 2),
          dup: _messageUint(inner, 3) != 0,
        );
      case 7:
        return SendFailedEvent(
          cmid: _messageString(inner, 1),
          retryable: _messageUint(inner, 2) != 0,
        );
      case 8:
        // int32 负数在 protobuf 里按 64 位补码编码;取低 32 位还原。
        return ErrorEvent(
          code: _messageUint(inner, 1).toSigned(32),
          msg: _messageString(inner, 2),
        );
      case 9:
        return KickedEvent(_messageString(inner, 1));
      case 10:
        return FatalEvent(_messageString(inner, 1));
      case 11:
        return HistoryRequestedEvent(
          conv: _messageString(inner, 1),
          fromSeq: _messageUint(inner, 2),
        );
      case 12:
        return HistoryPageEvent(
          reqId: _messageUint(inner, 1),
          conv: _messageString(inner, 2),
          records: _messages(inner, 3)
              .map(_decodeHistoryRecord)
              .toList(growable: false),
          hasMore: _messageUint(inner, 4) != 0,
          older: _messageUint(inner, 5).toSigned(32),
        );
      case 13:
        return ReadAckedEvent(
          conv: _messageString(inner, 1),
          lastSeq: _messageUint(inner, 2),
        );
      case 14:
        return ReadQueryResultEvent(
          // ReadState 字段:conv=1(string)、uid=2、last_seq=3、updated_ts=4。
          // 之前按 1/2 读,uid 会被当成已读位置(显示成「已读到 10000003」)。
          reads: _messages(inner, 1)
              .map((b) => ReadStateItem(
                    uid: _messageUint(b, 2),
                    lastSeq: _messageUint(b, 3),
                  ))
              .toList(growable: false),
        );
      case 15:
        return DialogsPageEvent(
          dialogs:
              _messages(inner, 1).map(_decodeDialog).toList(growable: false),
        );
      case 16:
        return ConvOpDoneEvent(
          reqId: _messageUint(inner, 1),
          ok: _messageUint(inner, 2) != 0,
          code: _messageUint(inner, 3).toSigned(32),
          msg: _messageString(inner, 4),
        );
      case 17:
        return ExportResultEvent(
          reqId: _messageUint(inner, 1),
          ok: _messageUint(inner, 2) != 0,
          payload: _messageBytes(inner, 3),
        );
      case 18:
        return ReadReceiptEvent(
          conv: _messageString(inner, 1),
          readerUid: _messageUint(inner, 2),
          lastSeq: _messageUint(inner, 3),
          ts: _messageUint(inner, 4),
        );
      case 19:
        return MembersPageEvent(
          reqId: _messageUint(inner, 1),
          members:
              _messages(inner, 2).map(_decodeMember).toList(growable: false),
          info: _messages(inner, 3).isEmpty
              ? null
              : _decodeConvInfo(_messages(inner, 3).first),
        );
      case 20:
        return ProfilesPageEvent(
          reqId: _messageUint(inner, 1),
          profiles:
              _messages(inner, 2).map(_decodeProfile).toList(growable: false),
        );
      case 21:
        return MessageQueryPageEvent(
          reqId: _messageUint(inner, 1),
          records: _messages(inner, 2)
              .map(_decodeStoredMessage)
              .toList(growable: false),
          hasMore: _messageUint(inner, 3) != 0,
          nextBeforeSeq: _messageUint(inner, 4),
          nextBeforeTs: _messageUint(inner, 5),
        );
      case 22:
        return LocalStatsResultEvent(
          reqId: _messageUint(inner, 1),
          msgCount: _messageUint(inner, 2),
          convCount: _messageUint(inner, 3),
          pendingCount: _messageUint(inner, 4),
          dbBytes: _messageUint(inner, 5),
        );
      case 23:
        return ClearedResultEvent(
          reqId: _messageUint(inner, 1),
          deleted: _messageUint(inner, 2),
        );
      default:
        return UnknownEvent(field, inner);
    }
  }
  return UnknownEvent(0, bytes);
}

StoreCmdReply _decodeStoreCmd(Uint8List bytes) {
  final r = _Reader(bytes);
  var id = 0;
  var commandField = 0;
  Uint8List payload = Uint8List(0);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (wire != 2) {
      if (field == 100 && wire == 0) {
        id = r.varint();
      } else {
        r.skip(wire);
      }
      continue;
    }
    final inner = r.bytes();
    if (commandField == 0) {
      commandField = field;
      payload = inner;
    }
  }
  return StoreCmdReply(id: id, commandField: commandField, payload: payload);
}

Uint8List _messageBytes(List<int> message, int wantField) {
  final r = _Reader(message);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (field == wantField && wire == 2) return r.bytes();
    r.skip(wire);
  }
  return Uint8List(0);
}

/// 同 [_messageBytes],但字段不存在时返回 null(区分"没带"与"空字节")。
Uint8List? _optionalBytes(List<int> message, int wantField) {
  final r = _Reader(message);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (field == wantField && wire == 2) return r.bytes();
    r.skip(wire);
  }
  return null;
}

List<Uint8List> _messages(List<int> message, int wantField) {
  final out = <Uint8List>[];
  final r = _Reader(message);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (field == wantField && wire == 2) {
      out.add(r.bytes());
      continue;
    }
    r.skip(wire);
  }
  return out;
}

int _messageUint(List<int> message, int wantField) {
  final r = _Reader(message);
  while (!r.done) {
    final key = r.varint();
    final field = key >> 3;
    final wire = key & 7;
    if (field == wantField && wire == 0) return r.varint();
    r.skip(wire);
  }
  return 0;
}

String _messageString(List<int> message, int wantField) {
  final bytes = _messageBytes(message, wantField);
  if (bytes.isEmpty) return '';
  return utf8.decode(bytes, allowMalformed: true);
}

// ---------------------------------------------------------------------------
// 线格式 primitives
// ---------------------------------------------------------------------------

class _Writer {
  final BytesBuilder _out = BytesBuilder(copy: false);

  void varint(int value) {
    assert(value >= 0, 'varint only supports non-negative values');
    var v = value;
    while (v >= 0x80) {
      _out.addByte((v & 0x7f) | 0x80);
      v >>>= 7;
    }
    _out.addByte(v);
  }

  void tag(int field, int wire) => varint((field << 3) | wire);

  void uint(int field, int value) {
    if (value == 0) return;
    tag(field, 0);
    varint(value);
  }

  void bytes(int field, List<int>? value) {
    if (value == null || value.isEmpty) return;
    tag(field, 2);
    varint(value.length);
    _out.add(value);
  }

  void message(int field, List<int> value) {
    tag(field, 2);
    varint(value.length);
    _out.add(value);
  }

  void string(int field, String value) {
    if (value.isEmpty) return;
    final encoded = utf8.encode(value);
    tag(field, 2);
    varint(encoded.length);
    _out.add(encoded);
  }

  Uint8List take() => _out.toBytes();
}

class _Reader {
  _Reader(List<int> bytes)
      : _bytes = bytes is Uint8List ? bytes : Uint8List.fromList(bytes);
  final Uint8List _bytes;
  int _pos = 0;

  bool get done => _pos >= _bytes.length;

  int varint() {
    var result = 0;
    var shift = 0;
    while (true) {
      if (_pos >= _bytes.length) {
        throw const FormatException('truncated varint');
      }
      final b = _bytes[_pos++];
      result |= (b & 0x7f) << shift;
      if ((b & 0x80) == 0) return result;
      shift += 7;
      if (shift > 63) throw const FormatException('varint overflow');
    }
  }

  Uint8List bytes() {
    final n = varint();
    if (n < 0 || _pos + n > _bytes.length) {
      throw const FormatException('truncated bytes');
    }
    final out = Uint8List.sublistView(_bytes, _pos, _pos + n);
    _pos += n;
    return Uint8List.fromList(out);
  }

  void skip(int wire) {
    switch (wire) {
      case 0:
        varint();
      case 1:
        _pos += 8;
      case 2:
        final n = varint();
        _pos += n;
      case 5:
        _pos += 4;
      default:
        throw FormatException('unsupported wire type $wire');
    }
    if (_pos > _bytes.length) throw const FormatException('truncated skip');
  }
}
