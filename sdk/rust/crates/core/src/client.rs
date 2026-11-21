//! 客户端门面:把 Session(L2)、Sync(L3)、wire(L1)、proto 串成一个可驱动的整体。
//!
//! 适配层只做两件事:
//!   1. 把底层事件喂进来(`on_connected` / `on_data` / `on_timer` / ...);
//!   2. 执行返回的 [`ClientCmd`](写帧、开关 socket、排定时器)。
//!
//! 这样 native 与 wasm 壳都不需要理解"什么时候发 AUTH/补拉/重发"。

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
    Cursor { conv: String, last_seq: i64, max_seq: i64 },
    RecordRevoked { conv: String, target_seq: i64, revoke_seq: i64 },
    SendAcked { cmid: String, seq: i64, dup: bool },
    SendFailed { cmid: String, retryable: bool },
    /// 服务端错误帧(网关本地错误;业务拒绝不在这个通道)。
    Error { code: i32, msg: String },
    Kicked { reason: String },
    Fatal { reason: String },
    /// 已发起补拉(适配层不需要处理,仅可观测)。
    HistoryRequested { conv: String, from_seq: i64 },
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
        { let cmds = self.session.start(); self.session_outcome(cmds) }
    }

    pub fn on_connected(&mut self) -> Outcome {
        { let cmds = self.session.on_connected(); self.session_outcome(cmds) }
    }

    pub fn provide_token(&mut self, token: String) -> Outcome {
        { let cmds = self.session.provide_token(token); self.session_outcome(cmds) }
    }

    pub fn on_timer(&mut self, id: TimerId, generation: u64) -> Outcome {
        { let cmds = self.session.on_timer(id, generation); self.session_outcome(cmds) }
    }

    pub fn on_socket_closed(&mut self) -> Outcome {
        self.inbuf.clear();
        { let cmds = self.session.on_socket_closed(); self.session_outcome(cmds) }
    }

    pub fn on_network_changed(&mut self) -> Outcome {
        self.inbuf.clear();
        { let cmds = self.session.on_network_changed(); self.session_outcome(cmds) }
    }

    pub fn on_background(&mut self) -> Outcome {
        { let cmds = self.session.on_background(); self.session_outcome(cmds) }
    }

    pub fn on_foreground(&mut self) -> Outcome {
        { let cmds = self.session.on_foreground(); self.session_outcome(cmds) }
    }

    /// 订阅会话:补拉积压、开始交付。
    pub fn subscribe(&mut self, conv: &str) -> Outcome {
        let effects = self.sync.subscribe(conv);
        self.from_effects(effects)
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
                out.cmds.push(ClientCmd::SendFrame(self.frame(CMD_SEND, seq, payload)));
            }
            _ => unreachable!("on_send only yields SendStart"),
        }
        out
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
                    out.push({ let cmds = self.session.on_unsupported_proto(); self.session_outcome(cmds) });
                    break;
                }
            }
        }
        out
    }

    fn on_frame(&mut self, frame: Frame) -> Outcome {
        let mut out = { let cmds = self.session.on_activity(); self.session_outcome(cmds) };
        match frame.cmd {
            CMD_AUTH_OK => match proto::AuthOK::decode(&frame.payload) {
                Ok(ack) => out.push({ let cmds = self.session.on_auth_ok(ack.uid); self.session_outcome(cmds) }),
                Err(err) => out.events.push(ClientEvent::Error { code: 0, msg: err.to_string() }),
            },
            CMD_SEND_ACK => match proto::SendAck::decode(&frame.payload) {
                Ok(ack) => {
                    let effects = self.sync.on_send_ack(&ack.cmid, ack.seq, ack.dup);
                    out.push(self.from_effects(effects));
                }
                Err(err) => out.events.push(ClientEvent::Error { code: 0, msg: err.to_string() }),
            },
            CMD_ERROR => match proto::Error::decode(&frame.payload) {
                Ok(err) => out.events.push(ClientEvent::Error {
                    code: err.code,
                    msg: err.msg,
                }),
                Err(err) => out.events.push(ClientEvent::Error { code: 0, msg: err.to_string() }),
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
                    out.push(self.from_effects(effects));
                }
                Err(err) => out.events.push(ClientEvent::Error { code: 0, msg: err.to_string() }),
            },
            CMD_KICK => {
                let reason = proto::Kick::decode(&frame.payload)
                    .map(|k| k.reason)
                    .unwrap_or_default();
                out.events.push(ClientEvent::Kicked { reason });
                out.push({ let cmds = self.session.on_kick(); self.session_outcome(cmds) });
                self.inbuf.clear();
            }
            CMD_HISTORY_RESULT => {
                match proto::HistoryResult::decode(&frame.payload) {
                    Ok(result) => {
                        if let Some(conv) = self.history_inflight.remove(&frame.seq) {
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
                            let effects = self.sync.on_history_page(&conv, records, result.has_more);
                            out.push(self.from_effects(effects));
                        }
                    }
                    Err(err) => out.events.push(ClientEvent::Error { code: 0, msg: err.to_string() }),
                }
            }
            CMD_PONG => {}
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
                    out.cmds.push(ClientCmd::SendFrame(self.frame(CMD_AUTH, 0, payload)));
                }
                session::Cmd::SendPing => {
                    out.cmds.push(ClientCmd::SendFrame(self.frame(CMD_PING, 0, Vec::new())));
                }
                session::Cmd::NeedToken => out.events.push(ClientEvent::NeedToken),
                session::Cmd::StateChanged(state) => out.events.push(ClientEvent::StateChanged(state)),
                other => out.cmds.push(ClientCmd::Session(other)),
            }
        }
        out
    }

    fn from_effects(&mut self, effects: Vec<Effect>) -> Outcome {
        let mut out = Outcome::default();
        for effect in effects {
            match effect {
                Effect::Deliver(record) => out.events.push(ClientEvent::Deliver(record)),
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
                Effect::SendAcked { cmid, seq, dup } => {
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
                    let Some(uid) = self.session.uid() else { continue };
                    out.events.push(ClientEvent::HistoryRequested {
                        conv: conv.clone(),
                        from_seq,
                    });
                    let payload = proto::HistoryRequest {
                        uid,
                        conv: conv.clone(),
                        direction: DIRECTION_FORWARD,
                        seq: from_seq,
                        limit: limit.min(HISTORY_PAGE_LIMIT as u32) as i32,
                    }
                    .encode();
                    let seq = self.next_conn_seq();
                    self.history_inflight.insert(seq, conv);
                    out.cmds.push(ClientCmd::SendFrame(self.frame(CMD_HISTORY, seq, payload)));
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
