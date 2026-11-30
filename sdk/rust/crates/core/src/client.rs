//! 客户端门面:把 Session(L2)、Sync(L3)、wire(L1)、proto 串成一个可驱动的整体。
//!
//! 适配层只做两件事:
//!   1. 把底层事件喂进来(`on_connected` / `on_data` / `on_timer` / ...);
//!   2. 执行返回的 [`ClientCmd`](写帧、开关 socket、排定时器)。
//!
//! 这样 native 与 wasm 壳都不需要理解"什么时候发 AUTH/补拉/重发"。

use crate::control;
use crate::model::{Effect, Kind, Record};
use crate::proto;
use crate::session::{self, CloseReason, Session, SessionConfig, State, TimerId};
use crate::sync::Sync;
use crate::wire::{Codec, CodecConfig, Frame};

const CMD_AUTH: u16 = 1;
const CMD_AUTH_OK: u16 = 2;
const CMD_SEND: u16 = 3;
const CMD_SEND_ACK: u16 = 4;
const CMD_PING: u16 = 5;
const CMD_PONG: u16 = 6;
const CMD_ERROR: u16 = 7;
const CMD_PUSH: u16 = 8;
const CMD_KICK: u16 = 9;
const CMD_HISTORY: u16 = 10;
const CMD_HISTORY_RESULT: u16 = 11;
const CMD_HISTORY_EXPORT_CREATE: u16 = 12;
const CMD_HISTORY_EXPORT_CREATE_RESULT: u16 = 13;
const CMD_HISTORY_EXPORT_GET: u16 = 14;
const CMD_HISTORY_EXPORT_GET_RESULT: u16 = 15;
const CMD_REVOKE: u16 = 16;
const CMD_REVOKE_ACK: u16 = 17;
const CMD_READ: u16 = 18;
const CMD_READ_ACK: u16 = 19;
const CMD_READ_QUERY: u16 = 20;
const CMD_READ_QUERY_RESULT: u16 = 21;
const CMD_DIALOGS: u16 = 22;
const CMD_DIALOGS_RESULT: u16 = 23;
const CMD_CONV_OP: u16 = 24;
const CMD_CONV_OP_RESULT: u16 = 25;
const CMD_CONV_MEMBERS: u16 = 26;
const CMD_CONV_MEMBERS_RESULT: u16 = 27;
const CMD_PROFILES: u16 = 28;
const CMD_PROFILES_RESULT: u16 = 29;

/// 历史方向:FORWARD = 2(见 proto/linkx/history/v1/history.proto)。
const DIRECTION_FORWARD: i32 = 2;
/// 单页补拉条数,与 Sync 的默认值保持一致。
const HISTORY_PAGE_LIMIT: i32 = 50;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    pub session: SessionConfig,
    pub codec: CodecConfig,
    /// AUTH 里上报的协议版本。
    pub proto_version: u32,
    /// 设备标识(顶号判定用,不承载安全语义)。
    pub device: String,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            session: SessionConfig::default(),
            codec: CodecConfig::gateway(),
            proto_version: 1,
            device: "linkx-sdk".into(),
        }
    }
}

/// 适配层要执行的动作。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientCmd {
    /// 交由 Session 处理:OpenSocket/CloseSocket/定时器等。
    Session(session::Cmd),
    /// 把字节写进当前连接(SDK 已完成分帧与 protobuf 编码)。
    SendFrame(Vec<u8>),
}

/// 交给业务层/宿主的事件。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientEvent {
    StateChanged(State),
    /// 宿主需要提供 token(第一次连接或刷新)。
    NeedToken,
    Deliver(Record),
    Cursor {
        conv: String,
        last_seq: i64,
        max_seq: i64,
    },
    RecordRevoked {
        conv: String,
        target_seq: i64,
        revoke_seq: i64,
    },
    SendAcked {
        cmid: String,
        seq: i64,
        dup: bool,
    },
    SendFailed {
        cmid: String,
        retryable: bool,
    },
    /// 服务端错误帧(网关本地错误;业务拒绝不在这个通道)。
    Error {
        code: i32,
        msg: String,
    },
    Kicked {
        reason: String,
    },
    Fatal {
        reason: String,
    },
    /// 已发起补拉(适配层不需要处理,仅可观测)。
    HistoryRequested {
        conv: String,
        from_seq: i64,
    },

    // ---- 宿主主动查询/操作的结果(2026-11-26 追加) ----
    /// 主动拉取的历史页(不推进 Sync 游标)。
    HistoryPage {
        req_id: u32,
        conv: String,
        records: Vec<Record>,
        has_more: bool,
        older: i32,
    },
    /// 已读上报结果:last_seq 是落库后的位置,可能比请求大。
    ReadAcked {
        conv: String,
        last_seq: i64,
    },
    ReadQueryResult {
        reads: Vec<proto::ReadState>,
    },
    DialogsPage {
        dialogs: Vec<proto::Dialog>,
    },
    ConvOpDone {
        req_id: u32,
        ok: bool,
        /// 业务拒绝时的网关错误码/文案(成功时 0 / 空串)。
        code: i32,
        msg: String,
    },
    MembersPage {
        req_id: u32,
        members: Vec<proto::ConvMember>,
        info: Option<proto::ConvInfo>,
    },
    ProfilesPage {
        req_id: u32,
        profiles: Vec<proto::Profile>,
    },
    /// 冷数据导出结果:payload 是网关原样的结果字节,SDK 不解析。
    ExportResult {
        req_id: u32,
        ok: bool,
        payload: Vec<u8>,
    },
    /// 已读回执(push kind="read",单聊对方已读)。不占 seq,不进消息流。
    ReadReceipt {
        conv: String,
        uid: i64,
        seq: i64,
        ts: i64,
    },
}

/// 一条在途请求(用连接内 seq 关联响应)。
#[derive(Debug, Clone, PartialEq, Eq)]
struct ReqInflight {
    kind: ReqKind,
    req_id: u32,
    conv: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReqKind {
    History,
    ConvOp,
    ExportCreate,
    ExportGet,
    Members,
    Profiles,
}

/// 一次调用的结果(动作 + 事件)。
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub cmds: Vec<ClientCmd>,
    pub events: Vec<ClientEvent>,
}

impl Outcome {
    fn push(&mut self, other: Outcome) {
        self.cmds.extend(other.cmds);
        self.events.extend(other.events);
    }
}

/// 客户端门面。一个账号一个实例。
pub struct Client {
    cfg: ClientConfig,
    session: Session,
    sync: Sync,
    codec: Codec,
    inbuf: Vec<u8>,
    conn_seq: u32,
    /// 在途补拉的 连接内 seq -> conv(历史应答没有 conv 字段,只能按请求关联)。
    history_inflight: std::collections::HashMap<u32, String>,
    /// 宿主主动请求的在途表(历史页/导出/成员/资料)。
    req_inflight: std::collections::HashMap<u32, ReqInflight>,
    /// 在途撤回:cmid -> (conv, target_seq)。
    ///
    /// RevokeAck 只回 cmid 和撤回记录自己的 seq,不带 target_seq —— 事件层
    /// 要拿 target_seq 去标记原消息,只能靠这张表把 cmid 关联回来。
    revoke_inflight: std::collections::HashMap<String, (String, i64)>,
    /// 自己刚确认的发送:(conv,seq) -> cmid。
    ///
    /// 服务端的 Push 不带 cmid(协议里它是「客户端消息 id」,只在 Send/SendAck
    /// 上出现),所以收到自己的推送时用这张表把 cmid 补回去,本地库才能
    /// 按 cmid 去重/查询。只保留最近若干条:没订阅的会话永远等不到推送,
    /// 不设上限会慢慢涨。
    acked: std::collections::HashMap<(String, i64), String>,
}

impl Client {
    pub fn new(cfg: ClientConfig) -> Self {
        let codec = Codec::new(cfg.codec).expect("client codec config must be valid");
        Self {
            session: Session::new(cfg.session),
            sync: Sync::new(),
            codec,
            inbuf: Vec::new(),
            conn_seq: 0,
            history_inflight: std::collections::HashMap::new(),
            req_inflight: std::collections::HashMap::new(),
            revoke_inflight: std::collections::HashMap::new(),
            acked: std::collections::HashMap::new(),
            cfg,
        }
    }

    pub fn state(&self) -> State {
        self.session.state()
    }

    pub fn uid(&self) -> Option<i64> {
        self.session.uid()
    }

    /// 启动连接。
    pub fn start(&mut self) -> Outcome {
        {
            let cmds = self.session.start();
            self.session_outcome(cmds)
        }
    }

    pub fn on_connected(&mut self) -> Outcome {
        {
            let cmds = self.session.on_connected();
            self.session_outcome(cmds)
        }
    }

    pub fn provide_token(&mut self, token: String) -> Outcome {
        {
            let cmds = self.session.provide_token(token);
            self.session_outcome(cmds)
        }
    }

    pub fn on_timer(&mut self, id: TimerId, generation: u64) -> Outcome {
        {
            let cmds = self.session.on_timer(id, generation);
            self.session_outcome(cmds)
        }
    }

    pub fn on_socket_closed(&mut self) -> Outcome {
        self.inbuf.clear();
        {
            let cmds = self.session.on_socket_closed();
            self.session_outcome(cmds)
        }
    }

    pub fn on_network_changed(&mut self) -> Outcome {
        self.inbuf.clear();
        {
            let cmds = self.session.on_network_changed();
            self.session_outcome(cmds)
        }
    }

    pub fn on_background(&mut self) -> Outcome {
        {
            let cmds = self.session.on_background();
            self.session_outcome(cmds)
        }
    }

    pub fn on_foreground(&mut self) -> Outcome {
        {
            let cmds = self.session.on_foreground();
            self.session_outcome(cmds)
        }
    }

    /// 订阅会话:补拉积压、开始交付。
    pub fn subscribe(&mut self, conv: &str) -> Outcome {
        let effects = self.sync.subscribe(conv);
        self.effects_to_outcome(effects)
    }

    pub fn unsubscribe(&mut self, conv: &str) -> Outcome {
        self.sync.unsubscribe(conv);
        Outcome::default()
    }

    /// 发送一条消息。content 是 `linkx.msg.v1.Content` 的字节。
    pub fn send(&mut self, conv: &str, cmid: &str, content: Vec<u8>) -> Outcome {
        if self.session.state() != State::Ready {
            return Outcome {
                cmds: Vec::new(),
                events: vec![ClientEvent::Error {
                    code: 0,
                    msg: "客户端未就绪,消息未发送".into(),
                }],
            };
        }
        let effect = self.sync.on_send(crate::model::PendingSend {
            cmid: cmid.to_owned(),
            conv: conv.to_owned(),
            payload: content.clone(),
        });
        let mut out = Outcome::default();
        match effect {
            Effect::SendStart { cmid, .. } => {
                let payload = proto::SendRequest {
                    conv: conv.to_owned(),
                    cmid: cmid.clone(),
                    body: content,
                }
                .encode();
                let seq = self.next_conn_seq();
                out.cmds
                    .push(ClientCmd::SendFrame(self.frame(CMD_SEND, seq, payload)));
            }
            _ => unreachable!("on_send only yields SendStart"),
        }
        out
    }

    /// 撤回自己发的消息。content 不需要带:撤回的正文由服务端构造
    /// (target_sender 只有库里有,客户端自报可伪造)。
    pub fn revoke(&mut self, conv: &str, cmid: &str, target_seq: i64) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        if conv.is_empty() || cmid.is_empty() || target_seq <= 0 {
            return Outcome {
                cmds: Vec::new(),
                events: vec![ClientEvent::Error {
                    code: 0,
                    msg: "撤回参数不合法".into(),
                }],
            };
        }
        self.revoke_inflight
            .insert(cmid.to_owned(), (conv.to_owned(), target_seq));
        let payload = proto::RevokeRequest {
            conv: conv.to_owned(),
            cmid: cmid.to_owned(),
            target_seq,
        }
        .encode();
        self.send_now(CMD_REVOKE, payload).1
    }

    // ---- 宿主主动查询/操作(2026-11-26 追加) ----

    fn not_ready() -> Outcome {
        Outcome {
            cmds: Vec::new(),
            events: vec![ClientEvent::Error {
                code: 0,
                msg: "客户端未就绪,请求未发送".into(),
            }],
        }
    }

    fn send_now(&mut self, cmd: u16, payload: Vec<u8>) -> (u32, Outcome) {
        let seq = self.next_conn_seq();
        let out = Outcome {
            cmds: vec![ClientCmd::SendFrame(self.frame(cmd, seq, payload))],
            events: Vec::new(),
        };
        (seq, out)
    }

    /// 主动拉一段历史。direction 与 gateway 一致(1=BACKWARD, 2=FORWARD)。
    pub fn history(
        &mut self,
        conv: &str,
        direction: i32,
        seq: i64,
        limit: i32,
        req_id: u32,
    ) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let payload = proto::HistoryRequest {
            conv: conv.to_owned(),
            direction,
            seq,
            limit,
        }
        .encode();
        let (conn, out) = self.send_now(CMD_HISTORY, payload);
        self.req_inflight.insert(
            conn,
            ReqInflight {
                kind: ReqKind::History,
                req_id,
                conv: conv.to_owned(),
            },
        );
        out
    }

    /// 上报已读位置(幂等、只前进)。
    pub fn mark_read(&mut self, conv: &str, seq: i64) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let payload = proto::ReadRequest {
            conv: conv.to_owned(),
            seq,
        }
        .encode();
        self.send_now(CMD_READ, payload).1
    }

    /// 查某个会话里若干 uid 的已读位置。
    pub fn read_query(&mut self, conv: &str, uids: Vec<i64>) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let payload = proto::ReadQuery {
            conv: conv.to_owned(),
            uids,
        }
        .encode();
        self.send_now(CMD_READ_QUERY, payload).1
    }

    /// 拉群会话列表(只含群,单聊由宿主本地维护)。
    pub fn dialogs(&mut self) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        self.send_now(CMD_DIALOGS, Vec::new()).1
    }

    /// 群管理操作。op 是 gateway ConvOpRequest 的原始字节。
    pub fn conv_op(&mut self, op: Vec<u8>) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let (conn, out) = self.send_now(CMD_CONV_OP, op);
        // 失败走的是 CMD_ERROR(网关用请求帧的 seq 关联),不登记就分不出
        // 「哪个操作失败了」——客户端只能等到 8 秒超时。
        self.req_inflight.insert(
            conn,
            ReqInflight {
                kind: ReqKind::ConvOp,
                req_id: 0,
                conv: String::new(),
            },
        );
        out
    }

    /// 拉群成员列表。
    pub fn members(&mut self, conv: &str, include_left: bool, req_id: u32) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let payload = proto::ConvMembersRequest {
            conv: conv.to_owned(),
            include_left,
        }
        .encode();
        let (conn, out) = self.send_now(CMD_CONV_MEMBERS, payload);
        self.req_inflight.insert(
            conn,
            ReqInflight {
                kind: ReqKind::Members,
                req_id,
                conv: conv.to_owned(),
            },
        );
        out
    }

    /// 批量取用户资料。
    pub fn profiles(&mut self, uids: Vec<i64>, req_id: u32) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let payload = proto::ProfilesRequest { uids }.encode();
        let (conn, out) = self.send_now(CMD_PROFILES, payload);
        self.req_inflight.insert(
            conn,
            ReqInflight {
                kind: ReqKind::Profiles,
                req_id,
                conv: String::new(),
            },
        );
        out
    }

    /// 建冷数据导出任务。
    pub fn export_create(
        &mut self,
        conv: &str,
        direction: i32,
        seq: i64,
        limit: i32,
        req_id: u32,
    ) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let payload = proto::ExportCreateRequest {
            conv: conv.to_owned(),
            direction,
            seq,
            limit,
        }
        .encode();
        let (conn, out) = self.send_now(CMD_HISTORY_EXPORT_CREATE, payload);
        self.req_inflight.insert(
            conn,
            ReqInflight {
                kind: ReqKind::ExportCreate,
                req_id,
                conv: conv.to_owned(),
            },
        );
        out
    }

    /// 轮询冷数据导出任务。`refresh=true` 时顺带重签下载令牌。
    pub fn export_get(&mut self, task_id: &str, refresh: bool, req_id: u32) -> Outcome {
        if self.session.state() != State::Ready {
            return Self::not_ready();
        }
        let payload = proto::ExportGetRequest {
            task_id: task_id.to_owned(),
            refresh,
        }
        .encode();
        let (conn, out) = self.send_now(CMD_HISTORY_EXPORT_GET, payload);
        self.req_inflight.insert(
            conn,
            ReqInflight {
                kind: ReqKind::ExportGet,
                req_id,
                conv: String::new(),
            },
        );
        out
    }

    /// 启动时回灌同步状态。必须在 Connect 之前调用一次。
    pub fn sync_state_loaded(
        &mut self,
        cursors: Vec<control::ConvCursor>,
        tombstones: Vec<control::Tombstone>,
        pending: Vec<control::PendingSendState>,
    ) -> Outcome {
        for c in cursors {
            self.sync.restore_cursor(&c.conv, c.last_seq, c.max_seq);
        }
        for t in tombstones {
            self.sync.restore_tombstone(&t.conv, t.target_seq);
        }
        for p in pending {
            self.sync.restore_pending(crate::model::PendingSend {
                cmid: p.cmid,
                conv: p.conv,
                payload: p.content,
            });
        }
        Outcome::default()
    }

    /// 喂入从 socket 读到的字节(可能包含多个帧,也可能只有半帧)。
    pub fn on_data(&mut self, bytes: &[u8]) -> Outcome {
        self.inbuf.extend_from_slice(bytes);
        let mut out = Outcome::default();
        loop {
            match self.codec.decode(&self.inbuf) {
                Ok((frame, used)) => {
                    self.inbuf.drain(..used);
                    out.push(self.on_frame(frame));
                }
                Err(crate::wire::WireError::Incomplete) => break,
                Err(err) => {
                    out.events.push(ClientEvent::Fatal {
                        reason: format!("协议错误: {err}"),
                    });
                    self.inbuf.clear();
                    out.push({
                        let cmds = self.session.on_unsupported_proto();
                        self.session_outcome(cmds)
                    });
                    break;
                }
            }
        }
        out
    }

    fn on_frame(&mut self, frame: Frame) -> Outcome {
        let mut out = {
            let cmds = self.session.on_activity();
            self.session_outcome(cmds)
        };
        match frame.cmd {
            CMD_AUTH_OK => match proto::AuthOK::decode(&frame.payload) {
                Ok(ack) => out.push({
                    let cmds = self.session.on_auth_ok(ack.uid);
                    self.session_outcome(cmds)
                }),
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_SEND_ACK => match proto::SendAck::decode(&frame.payload) {
                Ok(ack) => {
                    let effects = self.sync.on_send_ack(&ack.cmid, ack.seq, ack.dup);
                    out.push(self.effects_to_outcome(effects));
                }
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_REVOKE_ACK => match proto::RevokeAck::decode(&frame.payload) {
                Ok(ack) => {
                    // cmid 关联不到说明不是我们发的(或重连后丢了在途表):
                    // 撤回本身已经成功,只是事件没法定位 target_seq,交给
                    // 推送里的 kind=revoke 补上即可,这里不能报错。
                    if let Some((conv, target_seq)) = self.revoke_inflight.remove(&ack.cmid) {
                        out.events.push(ClientEvent::RecordRevoked {
                            conv,
                            target_seq,
                            revoke_seq: ack.seq,
                        });
                    }
                }
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_ERROR => match proto::Error::decode(&frame.payload) {
                Ok(err) => {
                    // 群操作的业务拒绝(越权/群主退群/已解散)走 ERROR 帧,
                    // 用请求帧 seq 关联回对应的操作,否则客户端只能等到超时。
                    match self.req_inflight.remove(&frame.seq) {
                        Some(req) if req.kind == ReqKind::ConvOp => {
                            out.events.push(ClientEvent::ConvOpDone {
                                req_id: req.req_id,
                                ok: false,
                                code: err.code,
                                msg: err.msg,
                            });
                        }
                        _ => out.events.push(ClientEvent::Error {
                            code: err.code,
                            msg: err.msg,
                        }),
                    }
                }
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_PUSH => match proto::Push::decode(&frame.payload) {
                Ok(push) => {
                    let record = Record {
                        conv: push.conv,
                        seq: push.seq,
                        ts: push.ts,
                        sender: push.sender.parse().unwrap_or(0),
                        kind: Kind::from_wire(&push.kind),
                        cmid: String::new(),
                        payload: push.body,
                    };
                    // kind=revoke:body 是 msgv1.Revoke,解出被撤回消息的 seq 交给 L3
                    // 记墓碑;解不出来也不影响交付(只少一个墓碑)。
                    let revoke_target = record
                        .kind
                        .eq(&Kind::Revoke)
                        .then(|| proto::Revoke::decode(&record.payload).ok())
                        .flatten()
                        .map(|r| r.target_seq);
                    let effects = self.sync.on_push(crate::model::Push {
                        record,
                        revoke_target,
                    });
                    out.push(self.effects_to_outcome(effects));
                }
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_KICK => {
                let reason = proto::Kick::decode(&frame.payload)
                    .map(|k| k.reason)
                    .unwrap_or_default();
                out.events.push(ClientEvent::Kicked { reason });
                out.push({
                    let cmds = self.session.on_kick();
                    self.session_outcome(cmds)
                });
                self.inbuf.clear();
            }
            CMD_HISTORY_RESULT => {
                match proto::HistoryResult::decode(&frame.payload) {
                    Ok(result) => {
                        // 同一条 CMD_HISTORY 有两个来源:宿主主动拉(要 req_id 回给宿主)
                        // 与内核缺口补拉(喂给 Sync)。先查宿主表,再查内部表。
                        if let Some(req) = self.req_inflight.remove(&frame.seq) {
                            if req.kind == ReqKind::History {
                                let records = result
                                    .msgs
                                    .into_iter()
                                    .map(|m| Record {
                                        conv: req.conv.clone(),
                                        seq: m.seq,
                                        ts: m.ts,
                                        sender: m.sender,
                                        kind: Kind::from_wire(&m.kind),
                                        cmid: String::new(),
                                        payload: m.body,
                                    })
                                    .collect();
                                out.events.push(ClientEvent::HistoryPage {
                                    req_id: req.req_id,
                                    conv: req.conv,
                                    records,
                                    has_more: result.has_more,
                                    older: result.older,
                                });
                            }
                        } else if let Some(conv) = self.history_inflight.remove(&frame.seq) {
                            let records = result
                                .msgs
                                .into_iter()
                                .map(|m| Record {
                                    conv: conv.clone(),
                                    seq: m.seq,
                                    ts: m.ts,
                                    sender: m.sender,
                                    kind: Kind::from_wire(&m.kind),
                                    cmid: String::new(),
                                    payload: m.body,
                                })
                                .collect();
                            let effects =
                                self.sync.on_history_page(&conv, records, result.has_more);
                            out.push(self.effects_to_outcome(effects));
                        }
                    }
                    Err(err) => out.events.push(ClientEvent::Error {
                        code: 0,
                        msg: err.to_string(),
                    }),
                }
            }
            CMD_PONG => {}
            CMD_READ_ACK => match proto::ReadAck::decode(&frame.payload) {
                Ok(ack) => out.events.push(ClientEvent::ReadAcked {
                    conv: ack.conv,
                    last_seq: ack.last_seq,
                }),
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_READ_QUERY_RESULT => match proto::ReadQueryResult::decode(&frame.payload) {
                Ok(rs) => out
                    .events
                    .push(ClientEvent::ReadQueryResult { reads: rs.reads }),
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_DIALOGS_RESULT => match proto::DialogsResult::decode(&frame.payload) {
                Ok(d) => out
                    .events
                    .push(ClientEvent::DialogsPage { dialogs: d.dialogs }),
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_CONV_OP_RESULT => {
                let req_id = self
                    .req_inflight
                    .remove(&frame.seq)
                    .map(|r| r.req_id)
                    .unwrap_or(0);
                out.events.push(ClientEvent::ConvOpDone {
                    req_id,
                    ok: true,
                    code: 0,
                    msg: String::new(),
                });
            }
            CMD_CONV_MEMBERS_RESULT => match proto::ConvMembersResult::decode(&frame.payload) {
                Ok(m) => {
                    let req_id = self
                        .req_inflight
                        .remove(&frame.seq)
                        .map(|r| r.req_id)
                        .unwrap_or(0);
                    out.events.push(ClientEvent::MembersPage {
                        req_id,
                        members: m.members,
                        info: m.info,
                    });
                }
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_PROFILES_RESULT => match proto::ProfilesResult::decode(&frame.payload) {
                Ok(p) => {
                    let req_id = self
                        .req_inflight
                        .remove(&frame.seq)
                        .map(|r| r.req_id)
                        .unwrap_or(0);
                    out.events.push(ClientEvent::ProfilesPage {
                        req_id,
                        profiles: p.profiles,
                    });
                }
                Err(err) => out.events.push(ClientEvent::Error {
                    code: 0,
                    msg: err.to_string(),
                }),
            },
            CMD_HISTORY_EXPORT_CREATE_RESULT | CMD_HISTORY_EXPORT_GET_RESULT => {
                let req_id = self
                    .req_inflight
                    .remove(&frame.seq)
                    .map(|r| r.req_id)
                    .unwrap_or(0);
                out.events.push(ClientEvent::ExportResult {
                    req_id,
                    ok: true,
                    payload: frame.payload.clone(),
                });
            }
            // 未知 Cmd 必须忽略:服务端加命令不应强制客户端升级。
            _ => {}
        }
        out
    }

    fn session_outcome(&mut self, session_cmds: Vec<session::Cmd>) -> Outcome {
        let mut out = Outcome::default();
        for cmd in session_cmds {
            match cmd {
                session::Cmd::Authenticate { token } => {
                    let payload = proto::AuthRequest {
                        token,
                        device: self.cfg.device.clone(),
                        proto: self.cfg.proto_version,
                    }
                    .encode();
                    out.cmds
                        .push(ClientCmd::SendFrame(self.frame(CMD_AUTH, 0, payload)));
                }
                session::Cmd::SendPing => {
                    out.cmds
                        .push(ClientCmd::SendFrame(self.frame(CMD_PING, 0, Vec::new())));
                }
                session::Cmd::NeedToken => out.events.push(ClientEvent::NeedToken),
                session::Cmd::StateChanged(state) => {
                    out.events.push(ClientEvent::StateChanged(state))
                }
                other => out.cmds.push(ClientCmd::Session(other)),
            }
        }
        out
    }

    fn effects_to_outcome(&mut self, effects: Vec<Effect>) -> Outcome {
        let mut out = Outcome::default();
        for effect in effects {
            match effect {
                Effect::ReadReceipt { conv, payload } => {
                    // 回执 body 是 read.v1.ReadReceipt;解不出来就丢弃 ——
                    // 回执是尽力而为的 UI 通知,坏了不值得打断连接。
                    if let Ok(receipt) = proto::ReadReceipt::decode(&payload) {
                        out.events.push(ClientEvent::ReadReceipt {
                            conv,
                            uid: receipt.uid,
                            seq: receipt.seq,
                            ts: receipt.ts,
                        });
                    }
                }
                Effect::Deliver(mut record) => {
                    // 推送不带 cmid;若是自己刚发的这条,用 ack 时记下的
                    // (conv,seq) 映射补上,本地库才能按 cmid 查。
                    if record.cmid.is_empty()
                        && let Some(cmid) = self.acked.remove(&(record.conv.clone(), record.seq))
                    {
                        record.cmid = cmid;
                    }
                    out.events.push(ClientEvent::Deliver(record))
                }
                Effect::Cursor {
                    conv,
                    last_seq,
                    max_seq,
                } => out.events.push(ClientEvent::Cursor {
                    conv,
                    last_seq,
                    max_seq,
                }),
                Effect::RecordRevoked {
                    conv,
                    target_seq,
                    revoke_seq,
                } => out.events.push(ClientEvent::RecordRevoked {
                    conv,
                    target_seq,
                    revoke_seq,
                }),
                Effect::SendAcked {
                    cmid,
                    conv,
                    seq,
                    dup,
                } => {
                    if !conv.is_empty() {
                        if self.acked.len() >= 256 {
                            self.acked.clear();
                        }
                        self.acked.insert((conv, seq), cmid.clone());
                    }
                    out.events.push(ClientEvent::SendAcked { cmid, seq, dup })
                }
                Effect::SendFailed { cmid, retryable } => {
                    out.events.push(ClientEvent::SendFailed { cmid, retryable })
                }
                Effect::FetchHistory {
                    conv,
                    from_seq,
                    limit,
                } => {
                    // gRPC HistoryService 需要 uid,但网关的 CMD_HISTORY 请求
                    // 由网关从连接取 uid;这里只填网关 HistoryRequest 的字段。
                    if self.session.uid().is_none() {
                        continue;
                    }
                    out.events.push(ClientEvent::HistoryRequested {
                        conv: conv.clone(),
                        from_seq,
                    });
                    let payload = proto::HistoryRequest {
                        conv: conv.clone(),
                        direction: DIRECTION_FORWARD,
                        seq: from_seq,
                        limit: limit.min(HISTORY_PAGE_LIMIT as u32) as i32,
                    }
                    .encode();
                    let seq = self.next_conn_seq();
                    self.history_inflight.insert(seq, conv);
                    out.cmds
                        .push(ClientCmd::SendFrame(self.frame(CMD_HISTORY, seq, payload)));
                }
                Effect::HistoryIdle { conv } => {
                    // 适配层可用退避定时器重试;P2 先只上报,不自动重排。
                    out.events.push(ClientEvent::Error {
                        code: 0,
                        msg: format!("补拉无进展: {conv}"),
                    });
                }
                Effect::Reset | Effect::SendStart { .. } => {}
            }
        }
        out
    }

    fn frame(&mut self, cmd: u16, seq: u32, payload: Vec<u8>) -> Vec<u8> {
        self.codec
            .encode(&Frame::new(cmd, seq, payload))
            .expect("frame always encodable")
    }

    fn next_conn_seq(&mut self) -> u32 {
        self.conn_seq = self.conn_seq.wrapping_add(1);
        self.conn_seq
    }
}

impl CloseReason {
    /// 供适配层日志使用(避免 CloseReason 被优化掉时无描述)。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reconnect => "reconnect",
            Self::Kicked => "kicked",
            Self::Lifecycle => "lifecycle",
        }
    }
}
