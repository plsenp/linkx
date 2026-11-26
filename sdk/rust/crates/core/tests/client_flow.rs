//! Client 门面:Session + Sync + wire + proto 的最小闭环。

use linkx_core::client::{Client, ClientCmd, ClientConfig, ClientEvent, Outcome};
use linkx_core::session::State;
use linkx_core::wire::{Codec, Frame};

fn client() -> Client {
    Client::new(ClientConfig::default())
}

fn inbound(cmd: u16, payload: Vec<u8>) -> Vec<u8> {
    Codec::gateway()
        .encode(&Frame::new(cmd, 0, payload))
        .expect("frame")
}

fn outbound(out: &Outcome) -> Vec<(u16, Vec<u8>)> {
    let codec = Codec::gateway();
    out.cmds
        .iter()
        .filter_map(|c| match c {
            ClientCmd::SendFrame(bytes) => {
                let (f, _) = codec.decode(bytes).expect("decode outbound");
                Some((f.cmd, f.payload))
            }
            _ => None,
        })
        .collect()
}

fn ready_client() -> Client {
    let mut c = client();
    c.start();
    c.on_connected();
    c.provide_token("tok".into());
    let out = c.on_data(&inbound(2, linkx_core::proto::AuthOK { uid: 42 }.encode()));
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::StateChanged(State::Ready)))
    );
    c
}

#[test]
fn start_emits_open_socket() {
    let mut c = client();
    let out = c.start();
    assert!(
        out.cmds
            .iter()
            .any(|c| matches!(c, ClientCmd::Session(linkx_core::session::Cmd::OpenSocket)))
    );
    assert_eq!(c.state(), State::Connecting);
}

#[test]
fn auth_flow_encodes_auth_request() {
    let mut c = client();
    c.start();
    let out = c.on_connected();
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::NeedToken))
    );
    let out = c.provide_token("tok".into());
    let frames = outbound(&out);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].0, 1, "CMD_AUTH");
    let req = linkx_core::proto::AuthRequest::decode(&frames[0].1).expect("auth request");
    assert_eq!(req.token, "tok");
}

#[test]
fn send_after_ready_encodes_send_request() {
    let mut c = ready_client();
    let out = c.send("c1", "m1", vec![1, 2, 3]);
    let frames = outbound(&out);
    assert_eq!(frames[0].0, 3, "CMD_SEND");
    let req = linkx_core::proto::SendRequest::decode(&frames[0].1).expect("send request");
    assert_eq!(req.conv, "c1");
    assert_eq!(req.cmid, "m1");
    assert_eq!(req.body, vec![1, 2, 3]);
}

#[test]
fn send_before_ready_is_rejected_locally() {
    let mut c = client();
    let out = c.send("c1", "m1", vec![]);
    assert!(outbound(&out).is_empty());
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::Error { .. }))
    );
}

#[test]
fn ack_is_mapped_to_send_acked() {
    let mut c = ready_client();
    c.send("c1", "m1", vec![]);
    let out = c.on_data(&inbound(
        4,
        linkx_core::proto::SendAck {
            cmid: "m1".into(),
            seq: 7,
            dup: false,
        }
        .encode(),
    ));
    assert!(out.events.iter().any(|e| matches!(
        e,
        ClientEvent::SendAcked { cmid, seq: 7, dup: false } if cmid == "m1"
    )));
}

#[test]
fn push_delivers_and_gap_requests_history() {
    let mut c = ready_client();
    c.subscribe("c1");
    let push = linkx_core::proto::Push {
        conv: "c1".into(),
        seq: 1,
        body: vec![9],
        sender: "42".into(),
        ts: 1000,
        kind: String::new(),
    };
    let out = c.on_data(&inbound(8, push.encode()));
    match out
        .events
        .iter()
        .find(|e| matches!(e, ClientEvent::Deliver(_)))
    {
        Some(ClientEvent::Deliver(r)) => {
            assert_eq!(r.seq, 1);
            assert_eq!(r.sender, 42);
        }
        other => panic!("want Deliver, got {other:?}"),
    }

    let gap = linkx_core::proto::Push { seq: 3, ..push };
    let out = c.on_data(&inbound(8, gap.encode()));
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::HistoryRequested { .. }))
    );
    let frames = outbound(&out);
    assert_eq!(frames[0].0, 10, "CMD_HISTORY");
    // 网关 HistoryRequest 的字段号:conv=1, direction=2, seq=3, limit=4。
    // 用黄金字节锁住,避免再次误用 gRPC ListRequest 的字段号(uid=1, conv=2...)。
    assert_eq!(
        frames[0].1,
        vec![0x0a, 0x02, b'c', b'1', 0x10, 0x02, 0x18, 0x01, 0x20, 0x32],
        "CMD_HISTORY 必须按 gateway.HistoryRequest 编码"
    );
    let req = linkx_core::proto::HistoryRequest::decode(&frames[0].1).expect("history request");
    assert_eq!(req.conv, "c1");
    assert_eq!(req.direction, 2, "FORWARD");
    assert_eq!(req.seq, 1, "从游标(已交付到 1)补拉");
    assert_eq!(req.limit, 50);
}

#[test]
fn multiple_frames_in_one_buffer() {
    let mut c = ready_client();
    c.subscribe("c1");
    let ack = inbound(
        4,
        linkx_core::proto::SendAck {
            cmid: "m1".into(),
            seq: 1,
            dup: false,
        }
        .encode(),
    );
    let push = inbound(
        8,
        linkx_core::proto::Push {
            conv: "c1".into(),
            seq: 1,
            body: vec![],
            sender: "1".into(),
            ts: 1,
            kind: String::new(),
        }
        .encode(),
    );
    let mut buf = ack;
    buf.extend_from_slice(&push);
    let out = c.on_data(&buf);
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::SendAcked { .. }))
    );
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::Deliver(_)))
    );
}

#[test]
fn partial_frame_is_buffered() {
    let mut c = ready_client();
    c.subscribe("c1");
    let frame = inbound(
        8,
        linkx_core::proto::Push {
            conv: "c1".into(),
            seq: 1,
            body: vec![],
            sender: "1".into(),
            ts: 1,
            kind: String::new(),
        }
        .encode(),
    );
    let (a, b) = frame.split_at(5);
    assert!(
        c.on_data(a)
            .events
            .iter()
            .all(|e| !matches!(e, ClientEvent::Deliver(_)))
    );
    let out = c.on_data(b);
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::Deliver(_)))
    );
}

#[test]
fn kick_is_terminal_and_ignores_later_frames() {
    let mut c = ready_client();
    let out = c.on_data(&inbound(
        9,
        linkx_core::proto::Kick {
            reason: "kicked".into(),
        }
        .encode(),
    ));
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::Kicked { .. }))
    );
    assert_eq!(c.state(), State::Kicked);
    let out = c.on_data(&inbound(
        8,
        linkx_core::proto::Push {
            conv: "c1".into(),
            seq: 1,
            body: vec![],
            sender: "1".into(),
            ts: 1,
            kind: String::new(),
        }
        .encode(),
    ));
    assert!(
        out.events
            .iter()
            .all(|e| !matches!(e, ClientEvent::Deliver(_)))
    );
}

#[test]
fn unknown_cmd_is_ignored() {
    let mut c = ready_client();
    let out = c.on_data(&inbound(200, vec![1, 2, 3]));
    assert!(out.events.is_empty());
    assert_eq!(c.state(), State::Ready);
}

#[test]
fn history_result_fills_gap_from_history_request() {
    let mut c = ready_client();
    c.subscribe("c1");
    // 1 已交付;3 是缺口 -> 自动发 HISTORY
    let p1 = linkx_core::proto::Push {
        conv: "c1".into(),
        seq: 1,
        body: vec![],
        sender: "1".into(),
        ts: 1,
        kind: String::new(),
    };
    c.on_data(&inbound(8, p1.encode()));
    let p3 = linkx_core::proto::Push { seq: 3, ..p1 };
    let out = c.on_data(&inbound(8, p3.encode()));
    let codec = Codec::gateway();
    let history = out
        .cmds
        .iter()
        .filter_map(|c| match c {
            ClientCmd::SendFrame(bytes) => Some(codec.decode(bytes).unwrap().0),
            _ => None,
        })
        .find(|f| f.cmd == 10)
        .expect("history frame");
    assert_eq!(history.seq, 1, "补拉锚点=已交付游标");

    let result = linkx_core::proto::HistoryResult {
        msgs: vec![linkx_core::proto::HistoryMessage {
            seq: 2,
            sender: 1,
            kind: String::new(),
            body: vec![],
            ts: 2,
        }],
        has_more: false,
        older: 0,
        gap_in_cold: false,
    };
    let frame = codec
        .encode(&Frame::new(11, history.seq, result.encode()))
        .unwrap();
    let out = c.on_data(&frame);
    // 历史页填上 2 后,缓存的 3 必须连续交付。
    let seqs: Vec<i64> = out
        .events
        .iter()
        .filter_map(|e| match e {
            ClientEvent::Deliver(r) => Some(r.seq),
            _ => None,
        })
        .collect();
    assert_eq!(seqs, vec![2, 3]);
}

#[test]
fn revoke_body_marks_tombstone() {
    let mut c = ready_client();
    c.subscribe("c1");
    let p1 = linkx_core::proto::Push {
        conv: "c1".into(),
        seq: 1,
        body: vec![],
        sender: "1".into(),
        ts: 1,
        kind: String::new(),
    };
    c.on_data(&inbound(8, p1.encode()));
    // 构造 msgv1.Revoke{target_seq:1} 的 body:field1 varint = 0x08 0x01
    let revoke = linkx_core::proto::Push {
        seq: 2,
        kind: "revoke".into(),
        body: vec![0x08, 0x01],
        ..p1
    };
    let out = c.on_data(&inbound(8, revoke.encode()));
    assert!(out.events.iter().any(|e| matches!(
        e,
        ClientEvent::RecordRevoked {
            target_seq: 1,
            revoke_seq: 2,
            ..
        }
    )));
    let seqs: Vec<i64> = out
        .events
        .iter()
        .filter_map(|e| match e {
            ClientEvent::Deliver(r) => Some(r.seq),
            _ => None,
        })
        .collect();
    assert_eq!(seqs, vec![2]);
}

// ===========================================================================
// 宿主主动查询/操作(2026-11-26 追加)
// ===========================================================================

fn inbound_seq(cmd: u16, seq: u32, payload: Vec<u8>) -> Vec<u8> {
    Codec::gateway()
        .encode(&Frame::new(cmd, seq, payload))
        .expect("frame")
}

/// 取第一帧的 (cmd, seq),用于给响应帧回填同一个 seq。
fn first_frame(out: &Outcome) -> (u16, u32) {
    let codec = Codec::gateway();
    for c in &out.cmds {
        if let ClientCmd::SendFrame(bytes) = c {
            let (f, _) = codec.decode(bytes).expect("decode outbound");
            return (f.cmd, f.seq);
        }
    }
    panic!("no outbound frame");
}

#[test]
fn sync_state_loaded_prevents_full_backfill() {
    let mut c = ready_client();
    // 回灌:本地已经看到 100,不应该再从 0 补拉。
    c.sync_state_loaded(
        vec![linkx_core::control::ConvCursor {
            conv: "c1".into(),
            last_seq: 100,
            max_seq: 100,
        }],
        vec![],
        vec![],
    );
    c.subscribe("c1");

    let push = linkx_core::proto::Push {
        conv: "c1".into(),
        seq: 102,
        body: vec![],
        sender: "1".into(),
        ts: 1,
        kind: String::new(),
    };
    let out = c.on_data(&inbound(8, push.encode()));
    assert!(
        out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::HistoryRequested { .. }))
    );
    let frames = outbound(&out);
    assert_eq!(frames[0].0, 10, "CMD_HISTORY");
    let req = linkx_core::proto::HistoryRequest::decode(&frames[0].1).unwrap();
    assert_eq!(req.seq, 100, "补拉锚点必须是回灌的游标,不是 0");
}

#[test]
fn host_history_request_returns_page_with_req_id() {
    let mut c = ready_client();
    let out = c.history("c1", 1, 50, 20, 7);
    let (cmd, seq) = first_frame(&out);
    assert_eq!(cmd, 10, "CMD_HISTORY");
    let req = linkx_core::proto::HistoryRequest::decode(&outbound(&out)[0].1).unwrap();
    assert_eq!(req.direction, 1, "BACKWARD");
    assert_eq!(req.seq, 50);

    let result = linkx_core::proto::HistoryResult {
        msgs: vec![linkx_core::proto::HistoryMessage {
            seq: 49,
            sender: 1,
            kind: String::new(),
            body: b"hi".to_vec(),
            ts: 9,
        }],
        has_more: true,
        older: 1,
        gap_in_cold: false,
    };
    let out = c.on_data(&inbound_seq(11, seq, result.encode()));
    let page = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::HistoryPage {
                req_id,
                records,
                has_more,
                older,
                ..
            } => Some((*req_id, records.len(), *has_more, *older)),
            _ => None,
        })
        .expect("history page");
    assert_eq!(page, (7, 1, true, 1));
}

#[test]
fn dialogs_request_returns_page() {
    let mut c = ready_client();
    let out = c.dialogs();
    let (cmd, seq) = first_frame(&out);
    assert_eq!(cmd, 22, "CMD_DIALOGS");

    let result = linkx_core::proto::DialogsResult {
        dialogs: vec![linkx_core::proto::Dialog {
            conv: "g:1".into(),
            last_seq: 9,
            last_read_seq: 4,
            unread: 5,
            name: "项目组".into(),
            avatar: String::new(),
            member_count: 3,
            owner_uid: 42,
        }],
    };
    let out = c.on_data(&inbound_seq(23, seq, result.encode()));
    let d = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::DialogsPage { dialogs } => Some(dialogs.clone()),
            _ => None,
        })
        .expect("dialogs page");
    assert_eq!(d.len(), 1);
    assert_eq!(d[0].name, "项目组");
    assert_eq!(d[0].unread, 5);
}

#[test]
fn profiles_request_returns_page() {
    let mut c = ready_client();
    let out = c.profiles(vec![1, 2], 3);
    let (cmd, seq) = first_frame(&out);
    assert_eq!(cmd, 28, "CMD_PROFILES");

    let result = linkx_core::proto::ProfilesResult {
        profiles: vec![linkx_core::proto::Profile {
            uid: 1,
            name: "张三".into(),
            avatar: String::new(),
            updated_ms: 5,
        }],
    };
    let out = c.on_data(&inbound_seq(29, seq, result.encode()));
    let p = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::ProfilesPage { req_id, profiles } => Some((*req_id, profiles.len())),
            _ => None,
        })
        .expect("profiles page");
    assert_eq!(p, (3, 1));
}

#[test]
fn read_ack_carries_server_position() {
    let mut c = ready_client();
    let out = c.mark_read("c1", 10);
    let (cmd, seq) = first_frame(&out);
    assert_eq!(cmd, 18, "CMD_READ");

    let ack = linkx_core::proto::ReadAck {
        conv: "c1".into(),
        last_seq: 12,
    };
    let out = c.on_data(&inbound_seq(19, seq, ack.encode()));
    let got = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::ReadAcked { conv, last_seq } => Some((conv.clone(), *last_seq)),
            _ => None,
        })
        .expect("read acked");
    assert_eq!(got, ("c1".into(), 12));
}

#[test]
fn members_request_returns_page() {
    let mut c = ready_client();
    let out = c.members("g:1", false, 9);
    let (cmd, seq) = first_frame(&out);
    assert_eq!(cmd, 26, "CMD_CONV_MEMBERS");

    let result = linkx_core::proto::ConvMembersResult {
        members: vec![linkx_core::proto::ConvMember {
            uid: 42,
            role: 3,
            state: 1,
            muted_until: 0,
            joined_ms: 7,
        }],
        info: Some(linkx_core::proto::ConvInfo {
            conv: "g:1".into(),
            name: "项目组".into(),
            avatar: String::new(),
            announcement: String::new(),
            owner_uid: 42,
            member_count: 1,
            created_ms: 7,
        }),
    };
    let out = c.on_data(&inbound_seq(27, seq, result.encode()));
    let got = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::MembersPage {
                req_id,
                members,
                info,
            } => Some((
                *req_id,
                members.len(),
                info.as_ref().map(|i| i.name.clone()),
            )),
            _ => None,
        })
        .expect("members page");
    assert_eq!(got, (9, 1, Some("项目组".to_string())));
}

/// 自己发的消息:推送里没有 cmid,交付时必须用 SendAck 时记下的
/// (conv,seq) 把它补回来 —— 否则本地库无法按 cmid 查询/去重。
#[test]
fn delivered_own_message_carries_cmid() {
    let mut c = ready_client();
    c.subscribe("c1");
    let _ = c.send("c1", "m1", b"hi".to_vec());

    // 服务端确认:cmid=m1, seq=1(刚订阅的会话第一条,不会触发补拉)
    let out = c.on_data(&inbound(
        4,
        linkx_core::proto::SendAck {
            cmid: "m1".into(),
            seq: 1,
            dup: false,
        }
        .encode(),
    ));
    assert!(out.events.iter().any(|e| matches!(
        e,
        ClientEvent::SendAcked { cmid, seq: 1, .. } if cmid == "m1"
    )));

    // 同一 seq 的推送到达:cmid 应被补上。
    let out = c.on_data(&inbound(
        8,
        linkx_core::proto::Push {
            conv: "c1".into(),
            seq: 1,
            body: b"hi".to_vec(),
            sender: "42".into(),
            ts: 100,
            kind: String::new(),
        }
        .encode(),
    ));
    let deliver = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::Deliver(r) => Some(r.clone()),
            _ => None,
        })
        .expect("deliver");
    assert_eq!(deliver.cmid, "m1");
    assert_eq!(deliver.seq, 1);

    // 别的会话里同序号的消息:没有 ack 关联,cmid 保持空。
    c.subscribe("c2");
    let out = c.on_data(&inbound(
        8,
        linkx_core::proto::Push {
            conv: "c2".into(),
            seq: 1,
            body: b"x".to_vec(),
            sender: "7".into(),
            ts: 101,
            kind: String::new(),
        }
        .encode(),
    ));
    let deliver = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::Deliver(r) => Some(r.clone()),
            _ => None,
        })
        .expect("deliver c2");
    assert!(deliver.cmid.is_empty());
}

/// 已读回执走独立事件,不混进 Deliver(否则宿主会把它当消息渲染/入库)。
#[test]
fn read_receipt_push_becomes_its_own_event() {
    let mut c = ready_client();
    c.subscribe("p:1:2");

    let out = c.on_data(&inbound(
        8,
        linkx_core::proto::Push {
            conv: "p:1:2".into(),
            seq: 0,
            body: linkx_core::proto::ReadReceipt {
                conv: "p:1:2".into(),
                uid: 2,
                seq: 9,
                ts: 1700000000000,
            }
            .encode(),
            sender: "0".into(),
            ts: 1700000000000,
            kind: "read".into(),
        }
        .encode(),
    ));
    let receipt = out
        .events
        .iter()
        .find_map(|e| match e {
            ClientEvent::ReadReceipt { conv, uid, seq, ts } => {
                Some((conv.clone(), *uid, *seq, *ts))
            }
            _ => None,
        })
        .expect("ReadReceipt 事件");
    assert_eq!(receipt, ("p:1:2".into(), 2, 9, 1700000000000));
    assert!(
        !out.events
            .iter()
            .any(|e| matches!(e, ClientEvent::Deliver(_))),
        "回执不能被当成消息交付"
    );
}
