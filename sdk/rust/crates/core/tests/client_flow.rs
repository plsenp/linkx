//! Client 门面:Session + Sync + wire + proto 的最小闭环。

use linkx_core::client::{Client, ClientCmd, ClientConfig, ClientEvent, Outcome};
use linkx_core::session::State;
use linkx_core::wire::{Codec, Frame};

fn client() -> Client {
    Client::new(ClientConfig::default())
}

fn inbound(cmd: u16, payload: Vec<u8>) -> Vec<u8> {
    Codec::gateway().encode(&Frame::new(cmd, 0, payload)).expect("frame")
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
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::StateChanged(State::Ready))));
    c
}

#[test]
fn start_emits_open_socket() {
    let mut c = client();
    let out = c.start();
    assert!(out.cmds.iter().any(|c| matches!(c, ClientCmd::Session(linkx_core::session::Cmd::OpenSocket))));
    assert_eq!(c.state(), State::Connecting);
}

#[test]
fn auth_flow_encodes_auth_request() {
    let mut c = client();
    c.start();
    let out = c.on_connected();
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::NeedToken)));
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
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::Error { .. })));
}

#[test]
fn ack_is_mapped_to_send_acked() {
    let mut c = ready_client();
    c.send("c1", "m1", vec![]);
    let out = c.on_data(&inbound(4, linkx_core::proto::SendAck { cmid: "m1".into(), seq: 7, dup: false }.encode()));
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
    match out.events.iter().find(|e| matches!(e, ClientEvent::Deliver(_))) {
        Some(ClientEvent::Deliver(r)) => {
            assert_eq!(r.seq, 1);
            assert_eq!(r.sender, 42);
        }
        other => panic!("want Deliver, got {other:?}"),
    }

    let gap = linkx_core::proto::Push { seq: 3, ..push };
    let out = c.on_data(&inbound(8, gap.encode()));
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::HistoryRequested { .. })));
    let frames = outbound(&out);
    assert_eq!(frames[0].0, 10, "CMD_HISTORY");
    let req = linkx_core::proto::HistoryRequest::decode(&frames[0].1).expect("history request");
    assert_eq!(req.conv, "c1");
    assert_eq!(req.direction, 2, "FORWARD");
    assert_eq!(req.seq, 1, "从游标(已交付到 1)补拉");
    assert_eq!(req.uid, 42);
}

#[test]
fn multiple_frames_in_one_buffer() {
    let mut c = ready_client();
    c.subscribe("c1");
    let ack = inbound(4, linkx_core::proto::SendAck { cmid: "m1".into(), seq: 1, dup: false }.encode());
    let push = inbound(8, linkx_core::proto::Push {
        conv: "c1".into(), seq: 1, body: vec![], sender: "1".into(), ts: 1, kind: String::new(),
    }.encode());
    let mut buf = ack;
    buf.extend_from_slice(&push);
    let out = c.on_data(&buf);
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::SendAcked { .. })));
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::Deliver(_))));
}

#[test]
fn partial_frame_is_buffered() {
    let mut c = ready_client();
    c.subscribe("c1");
    let frame = inbound(8, linkx_core::proto::Push {
        conv: "c1".into(), seq: 1, body: vec![], sender: "1".into(), ts: 1, kind: String::new(),
    }.encode());
    let (a, b) = frame.split_at(5);
    assert!(c.on_data(a).events.iter().all(|e| !matches!(e, ClientEvent::Deliver(_))));
    let out = c.on_data(b);
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::Deliver(_))));
}

#[test]
fn kick_is_terminal_and_ignores_later_frames() {
    let mut c = ready_client();
    let out = c.on_data(&inbound(9, linkx_core::proto::Kick { reason: "kicked".into() }.encode()));
    assert!(out.events.iter().any(|e| matches!(e, ClientEvent::Kicked { .. })));
    assert_eq!(c.state(), State::Kicked);
    let out = c.on_data(&inbound(8, linkx_core::proto::Push {
        conv: "c1".into(), seq: 1, body: vec![], sender: "1".into(), ts: 1, kind: String::new(),
    }.encode()));
    assert!(out.events.iter().all(|e| !matches!(e, ClientEvent::Deliver(_))));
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
    let p1 = linkx_core::proto::Push { conv: "c1".into(), seq: 1, body: vec![], sender: "1".into(), ts: 1, kind: String::new() };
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
        msgs: vec![linkx_core::proto::HistoryMessage { seq: 2, sender: 1, kind: String::new(), body: vec![], ts: 2 }],
        has_more: false,
    };
    let frame = codec.encode(&Frame::new(11, history.seq, result.encode())).unwrap();
    let out = c.on_data(&frame);
    // 历史页填上 2 后,缓存的 3 必须连续交付。
    let seqs: Vec<i64> = out.events.iter().filter_map(|e| match e {
        ClientEvent::Deliver(r) => Some(r.seq),
        _ => None,
    }).collect();
    assert_eq!(seqs, vec![2, 3]);
}

#[test]
fn revoke_body_marks_tombstone() {
    let mut c = ready_client();
    c.subscribe("c1");
    let p1 = linkx_core::proto::Push { conv: "c1".into(), seq: 1, body: vec![], sender: "1".into(), ts: 1, kind: String::new() };
    c.on_data(&inbound(8, p1.encode()));
    // 构造 msgv1.Revoke{target_seq:1} 的 body:field1 varint = 0x08 0x01
    let revoke = linkx_core::proto::Push { seq: 2, kind: "revoke".into(), body: vec![0x08, 0x01], ..p1 };
    let out = c.on_data(&inbound(8, revoke.encode()));
    assert!(out.events.iter().any(|e| matches!(
        e,
        ClientEvent::RecordRevoked { target_seq: 1, revoke_seq: 2, .. }
    )));
    let seqs: Vec<i64> = out.events.iter().filter_map(|e| match e { ClientEvent::Deliver(r) => Some(r.seq), _ => None }).collect();
    assert_eq!(seqs, vec![2]);
}
