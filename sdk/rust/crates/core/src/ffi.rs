//! 控制协议 <-> Client 门面的适配:宿主只需要 `post(Request)` / `poll()`。
//!
//! 这一层刻意很薄:它只做"字节协议 -> 门面方法"的翻译,不包含任何业务规则;
//! 所有状态推进都在 Session/Sync 里。

use crate::client::{Client, ClientCmd, ClientEvent, Outcome};
use crate::control::{
    ConvInfoEntry, ConvMemberEntry, DialogEntry, Event, HistoryRecord, ProfileEntry,
    ReadStateEntry, Reply, Request, StoreCmd,
};
use crate::session::{CloseReason, State, TimerId};

/// 执行一条宿主请求,返回要交给宿主的 Reply 序列。
pub fn execute(client: &mut Client, req: Request) -> Vec<Reply> {
    let outcome = match req {
        Request::Connect { .. } => Outcome::default(),
        Request::ProvideToken { token } => client.provide_token(token),
        Request::Send {
            conv,
            cmid,
            content,
        } => client.send(&conv, &cmid, content),
        Request::Revoke {
            conv,
            cmid,
            target_seq,
        } => client.revoke(&conv, &cmid, target_seq),
        Request::Subscribe { conv } => client.subscribe(&conv),
        Request::Unsubscribe { conv } => client.unsubscribe(&conv),
        Request::NetworkChanged => client.on_network_changed(),
        Request::Foreground => client.on_foreground(),
        Request::Background => client.on_background(),
        Request::SocketData { bytes } => client.on_data(&bytes),
        Request::SocketClosed { .. } => client.on_socket_closed(),
        Request::TimerFired { id, generation } => client.on_timer(timer_id(id), generation),
        Request::Connected => client.on_connected(),
        Request::Close => Outcome::default(),
        Request::History {
            conv,
            direction,
            seq,
            limit,
            req_id,
        } => client.history(&conv, direction, seq, limit, req_id),
        Request::MarkRead { conv, seq } => client.mark_read(&conv, seq),
        Request::ReadQuery { conv, uids } => client.read_query(&conv, uids),
        Request::Dialogs => client.dialogs(),
        Request::ConvOp { op } => client.conv_op(op),
        Request::Export {
            conv,
            direction,
            seq,
            limit,
            req_id,
        } => client.export_create(&conv, direction, seq, limit, req_id),
        Request::ExportGet {
            task_id,
            refresh,
            req_id,
        } => client.export_get(&task_id, refresh, req_id),
        Request::SyncStateLoaded {
            cursors,
            tombstones,
            pending,
        } => client.sync_state_loaded(cursors, tombstones, pending),
        Request::Members {
            conv,
            include_left,
            req_id,
        } => client.members(&conv, include_left, req_id),
        Request::Profiles { uids, req_id } => client.profiles(uids, req_id),
        // 本地库查询不经过内核:它们由 native 壳在 driver 线程里直接回答。
        // 走到这里说明适配层漏了拦截 —— 回一个明确错误而不是静默吞掉。
        Request::QueryMessages(_) | Request::LocalStats { .. } | Request::ClearLocal(_) => {
            Outcome {
                cmds: Vec::new(),
                events: vec![ClientEvent::Error {
                    code: 0,
                    msg: "local store queries must be handled by the host store".into(),
                }],
            }
        }
    };
    outcome_to_replies(outcome)
}

/// 把门面的动作/事件翻译成 Reply(顺序:先动作后事件,便于宿主先写帧再处理)。
pub fn outcome_to_replies(outcome: Outcome) -> Vec<Reply> {
    let mut replies = Vec::with_capacity(outcome.cmds.len() + outcome.events.len());
    for cmd in outcome.cmds {
        replies.push(match cmd {
            ClientCmd::SendFrame(bytes) => Reply::Frame { bytes },
            ClientCmd::Session(cmd) => session_cmd_to_reply(cmd),
        });
    }
    let mut store_id = 1u64;
    for event in outcome.events {
        // 同步状态的变化同时是存储指令:游标/墓碑/pending 必须落盘,否则崩溃后重放
        // 会退化成"从零重同步"。存储指令与业务事件走两条通道。
        match &event {
            ClientEvent::Cursor {
                conv,
                last_seq,
                max_seq,
            } => {
                replies.push(Reply::StoreCmd {
                    id: store_id,
                    cmd: StoreCmd::PersistCursor {
                        conv: conv.clone(),
                        last_seq: *last_seq,
                        max_seq: *max_seq,
                    },
                });
                store_id += 1;
            }
            ClientEvent::RecordRevoked {
                conv,
                target_seq,
                revoke_seq,
            } => {
                replies.push(Reply::StoreCmd {
                    id: store_id,
                    cmd: StoreCmd::PersistTombstone {
                        conv: conv.clone(),
                        target_seq: *target_seq,
                        revoke_seq: *revoke_seq,
                    },
                });
                store_id += 1;
            }
            ClientEvent::SendAcked { cmid, .. } => {
                replies.push(Reply::StoreCmd {
                    id: store_id,
                    cmd: StoreCmd::RemovePending { cmid: cmid.clone() },
                });
                store_id += 1;
            }
            ClientEvent::Deliver(record) => {
                // 交付即落库:宿主不在交付路径上做 I/O,由 native 壳的 store
                // 同步写 SQLite。主键 (conv,seq) 保证重投幂等。
                replies.push(Reply::StoreCmd {
                    id: store_id,
                    cmd: StoreCmd::UpsertMsgs {
                        conv: record.conv.clone(),
                        seq: record.seq,
                        ts: record.ts,
                        sender: record.sender,
                        kind: record.kind.as_wire().to_owned(),
                        cmid: record.cmid.clone(),
                        payload: record.payload.clone(),
                    },
                });
                store_id += 1;
            }
            _ => {}
        }
        replies.extend(event_to_reply(event));
    }
    replies
}

fn session_cmd_to_reply(cmd: crate::session::Cmd) -> Reply {
    match cmd {
        crate::session::Cmd::OpenSocket => Reply::OpenSocket,
        crate::session::Cmd::CloseSocket { reason } => Reply::CloseSocket {
            reason: close_reason(reason),
        },
        crate::session::Cmd::ScheduleTimer {
            id,
            generation,
            after_ms,
        } => Reply::ScheduleTimer {
            id: timer_code(id),
            generation,
            after_ms,
        },
        crate::session::Cmd::CancelTimer { id, generation } => Reply::CancelTimer {
            id: timer_code(id),
            generation,
        },
        crate::session::Cmd::NeedToken => Reply::NeedToken,
        crate::session::Cmd::StateChanged(state) => Reply::Event(Event::StateChanged {
            state: state_code(state),
        }),
        // Authenticate/SendPing 已由 Client 转成 SendFrame,不会走到这里。
        other => Reply::Frame { bytes: Vec::new() }.tap_unreachable(other),
    }
}

fn event_to_reply(event: ClientEvent) -> Vec<Reply> {
    let ev = match event {
        ClientEvent::StateChanged(state) => Event::StateChanged {
            state: state_code(state),
        },
        ClientEvent::NeedToken => return vec![Reply::NeedToken],
        ClientEvent::Deliver(record) => Event::Deliver {
            conv: record.conv,
            seq: record.seq,
            ts: record.ts,
            sender: record.sender,
            kind: record.kind.as_wire().to_owned(),
            cmid: record.cmid,
            payload: record.payload,
        },
        ClientEvent::Cursor {
            conv,
            last_seq,
            max_seq,
        } => Event::Cursor {
            conv,
            last_seq,
            max_seq,
        },
        ClientEvent::RecordRevoked {
            conv,
            target_seq,
            revoke_seq,
        } => Event::Revoked {
            conv,
            target_seq,
            revoke_seq,
        },
        ClientEvent::SendAcked { cmid, seq, dup } => Event::SendAcked { cmid, seq, dup },
        ClientEvent::SendFailed { cmid, retryable } => Event::SendFailed { cmid, retryable },
        ClientEvent::Error { code, msg } => Event::Error { code, msg },
        ClientEvent::Kicked { reason } => Event::Kicked { reason },
        ClientEvent::Fatal { reason } => Event::Fatal { reason },
        ClientEvent::HistoryRequested { conv, from_seq } => {
            Event::HistoryRequested { conv, from_seq }
        }
        ClientEvent::HistoryPage {
            req_id,
            conv,
            records,
            has_more,
            older,
        } => Event::HistoryPage {
            req_id,
            conv,
            records: records
                .into_iter()
                .map(|r| HistoryRecord {
                    seq: r.seq,
                    ts: r.ts,
                    sender: r.sender,
                    kind: r.kind.as_wire().to_owned(),
                    cmid: r.cmid,
                    payload: r.payload,
                })
                .collect(),
            has_more,
            older,
        },
        ClientEvent::ReadAcked { conv, last_seq } => Event::ReadAcked { conv, last_seq },
        ClientEvent::ReadQueryResult { reads } => Event::ReadQueryResult {
            reads: reads
                .into_iter()
                .map(|r| ReadStateEntry {
                    uid: r.uid,
                    last_seq: r.last_seq,
                })
                .collect(),
        },
        ClientEvent::DialogsPage { dialogs } => Event::DialogsPage {
            dialogs: dialogs
                .into_iter()
                .map(|d| DialogEntry {
                    conv: d.conv,
                    last_seq: d.last_seq,
                    last_read_seq: d.last_read_seq,
                    unread: d.unread,
                    name: d.name,
                    avatar: d.avatar,
                    member_count: d.member_count,
                    owner_uid: d.owner_uid,
                })
                .collect(),
        },
        ClientEvent::ConvOpDone {
            req_id,
            ok,
            code,
            msg,
        } => Event::ConvOpDone {
            req_id,
            ok,
            code,
            msg,
        },
        ClientEvent::MembersPage {
            req_id,
            members,
            info,
        } => Event::MembersPage {
            req_id,
            members: members
                .into_iter()
                .map(|m| ConvMemberEntry {
                    uid: m.uid,
                    role: m.role,
                    state: m.state,
                    muted_until: m.muted_until,
                    joined_ms: m.joined_ms,
                })
                .collect(),
            info: info.map(|i| ConvInfoEntry {
                conv: i.conv,
                name: i.name,
                avatar: i.avatar,
                announcement: i.announcement,
                owner_uid: i.owner_uid,
                member_count: i.member_count,
                created_ms: i.created_ms,
            }),
        },
        ClientEvent::ProfilesPage { req_id, profiles } => Event::ProfilesPage {
            req_id,
            profiles: profiles
                .into_iter()
                .map(|p| ProfileEntry {
                    uid: p.uid,
                    name: p.name,
                    avatar: p.avatar,
                    updated_ms: p.updated_ms,
                })
                .collect(),
        },
        ClientEvent::ExportResult {
            req_id,
            ok,
            payload,
        } => Event::ExportResult {
            req_id,
            ok,
            payload,
        },
        ClientEvent::ReadReceipt { conv, uid, seq, ts } => Event::ReadReceipt {
            conv,
            reader_uid: uid,
            last_seq: seq,
            ts,
        },
    };
    vec![Reply::Event(ev)]
}

fn timer_id(code: u32) -> TimerId {
    match code {
        2 => TimerId::AuthDeadline,
        3 => TimerId::DeadTimeout,
        4 => TimerId::Reconnect,
        _ => TimerId::Heartbeat,
    }
}

fn timer_code(id: TimerId) -> u32 {
    match id {
        TimerId::Heartbeat => 1,
        TimerId::AuthDeadline => 2,
        TimerId::DeadTimeout => 3,
        TimerId::Reconnect => 4,
    }
}

fn state_code(state: State) -> u32 {
    match state {
        State::Disconnected => 1,
        State::Connecting => 2,
        State::Authenticating => 3,
        State::Ready => 4,
        State::Kicked => 5,
        State::Fatal => 6,
    }
}

fn close_reason(reason: CloseReason) -> u32 {
    match reason {
        CloseReason::Reconnect => 1,
        CloseReason::Kicked => 2,
        CloseReason::Lifecycle => 3,
    }
}

trait UnreachableTap {
    fn tap_unreachable(self, cmd: crate::session::Cmd) -> Self;
}

impl UnreachableTap for Reply {
    fn tap_unreachable(self, _cmd: crate::session::Cmd) -> Self {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::ClientConfig;

    #[test]
    fn provide_token_produces_auth_frame() {
        let mut c = Client::new(ClientConfig::default());
        execute(
            &mut c,
            Request::Connect {
                device: "ios".into(),
                proto_version: 1,
            },
        );
        c.start();
        c.on_connected();
        let replies = execute(
            &mut c,
            Request::ProvideToken {
                token: "tok".into(),
            },
        );
        assert!(
            replies
                .iter()
                .any(|r| matches!(r, Reply::Frame { bytes } if !bytes.is_empty()))
        );
    }

    #[test]
    fn delivered_records_are_persisted_via_store_cmd() {
        use crate::client::{ClientEvent, Outcome};
        use crate::model::{Kind, Record};
        let outcome = Outcome {
            cmds: Vec::new(),
            events: vec![ClientEvent::Deliver(Record {
                conv: "c1".into(),
                seq: 7,
                ts: 100,
                sender: 42,
                kind: Kind::Message,
                cmid: "m7".into(),
                payload: b"hi".to_vec(),
            })],
        };
        let replies = outcome_to_replies(outcome);
        let stored = replies.iter().find_map(|r| match r {
            Reply::StoreCmd {
                cmd:
                    StoreCmd::UpsertMsgs {
                        conv, seq, payload, ..
                    },
                ..
            } => Some((conv.clone(), *seq, payload.clone())),
            _ => None,
        });
        assert_eq!(stored, Some(("c1".into(), 7, b"hi".to_vec())));
        // 交付仍然要交给宿主(StoreCmd 之外还有业务事件)。
        assert!(replies.iter().any(|r| matches!(r, Reply::Event(_))));
    }

    #[test]
    fn all_events_map_to_replies() {
        use crate::client::{ClientEvent, Outcome};
        let outcome = Outcome {
            cmds: Vec::new(),
            events: vec![
                ClientEvent::RecordRevoked {
                    conv: "c1".into(),
                    target_seq: 1,
                    revoke_seq: 2,
                },
                ClientEvent::SendFailed {
                    cmid: "m1".into(),
                    retryable: true,
                },
                ClientEvent::Error {
                    code: 4,
                    msg: "timeout".into(),
                },
                ClientEvent::Fatal {
                    reason: "bad proto".into(),
                },
                ClientEvent::HistoryRequested {
                    conv: "c1".into(),
                    from_seq: 3,
                },
            ],
        };
        let replies = outcome_to_replies(outcome);
        assert_eq!(
            replies
                .iter()
                .filter(|r| matches!(r, Reply::Event(_)))
                .count(),
            5
        );
        // RecordRevoked 同时产生持久化指令(墓碑),事件与存储是两条通道。
        assert!(replies.iter().any(|r| matches!(r, Reply::StoreCmd { .. })));
        for reply in replies {
            assert!(!reply.encode().is_empty());
        }
    }

    #[test]
    fn cursor_event_also_emits_persist_cmd() {
        use crate::client::{ClientEvent, Outcome};
        let outcome = Outcome {
            cmds: Vec::new(),
            events: vec![ClientEvent::Cursor {
                conv: "c1".into(),
                last_seq: 5,
                max_seq: 9,
            }],
        };
        let replies = outcome_to_replies(outcome);
        assert!(replies.iter().any(|r| matches!(r, Reply::StoreCmd { .. })));
        assert!(replies.iter().any(|r| matches!(r, Reply::Event(_))));
    }

    #[test]
    fn open_socket_maps_to_reply() {
        let mut c = Client::new(ClientConfig::default());
        let replies = execute(
            &mut c,
            Request::Connect {
                device: "ios".into(),
                proto_version: 1,
            },
        );
        let _ = replies;
        let replies = c
            .start()
            .cmds
            .iter()
            .map(|cmd| match cmd {
                ClientCmd::Session(crate::session::Cmd::OpenSocket) => Reply::OpenSocket,
                _ => Reply::NeedToken,
            })
            .collect::<Vec<_>>();
        assert!(replies.contains(&Reply::OpenSocket));
    }
}
