//! protobuf 适配层与 Go 服务端的字节对拍。
//!
//! `sdk/spec/messages.txt` 由 e2e/proto_spec_test.go 用 Go 的 proto.Marshal 生成;
//! 这里逐条 decode -> 校验字段 -> encode,要求与 Go 字节完全一致。任何一侧改字段
//! 编号/编码都会被这条测试拦下。

use std::path::Path;

use linkx_core::proto;

fn spec_lines() -> Vec<(String, Vec<u8>)> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../spec/messages.txt");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|e| panic!("read {}: {e}(先跑 UPDATE_MESSAGES=1)", path.display()));
    let mut out = Vec::new();
    for (lineno, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut fields = line.split_whitespace();
        let name = fields.next().expect("name").to_owned();
        let hex = fields.next().expect("hex");
        let bytes = if hex == "-" {
            Vec::new()
        } else {
            (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
                .collect()
        };
        assert_eq!(fields.next(), None, "line {}: extra fields", lineno + 1);
        out.push((name, bytes));
    }
    out
}

fn assert_roundtrip<T>(
    name: &str,
    bytes: &[u8],
    decode: impl Fn(&[u8]) -> Result<T, proto::ProtoError>,
    encode: impl Fn(&T) -> Vec<u8>,
) -> T {
    let decoded = decode(bytes).unwrap_or_else(|e| panic!("{name}: decode: {e}"));
    let re = encode(&decoded);
    assert_eq!(re, bytes, "{name}: re-encode mismatch");
    decoded
}

#[test]
fn golden_messages_match_go() {
    let lines = spec_lines();
    let mut seen = 0;
    for (name, bytes) in &lines {
        seen += 1;
        match name.as_str() {
            "auth_request" => {
                let m = assert_roundtrip(name, bytes, proto::AuthRequest::decode, |m| m.encode());
                assert_eq!(m.token, "t-1");
                assert_eq!(m.device, "ios");
                assert_eq!(m.proto, 2);
            }
            "auth_ok" => {
                let m = assert_roundtrip(name, bytes, proto::AuthOK::decode, |m| m.encode());
                assert_eq!(m.uid, 42);
            }
            "send_request" => {
                let m = assert_roundtrip(name, bytes, proto::SendRequest::decode, |m| m.encode());
                assert_eq!(m.conv, "c1");
                assert_eq!(m.cmid, "cm-1");
                assert!(!m.body.is_empty(), "body 必须是 Content 字节");
            }
            "send_ack" => {
                let m = assert_roundtrip(name, bytes, proto::SendAck::decode, |m| m.encode());
                assert_eq!(m.cmid, "cm-1");
                assert_eq!(m.seq, 12);
                assert!(m.dup);
            }
            "error" => {
                let m = assert_roundtrip(name, bytes, proto::Error::decode, |m| m.encode());
                assert_eq!(m.code, 4, "TIMEOUT");
                assert_eq!(m.msg, "wait seq timeout");
            }
            "kick" => {
                let m = assert_roundtrip(name, bytes, proto::Kick::decode, |m| m.encode());
                assert_eq!(m.reason, "another device logged in");
            }
            "push_text" => {
                let m = assert_roundtrip(name, bytes, proto::Push::decode, |m| m.encode());
                assert_eq!(m.conv, "c1");
                assert_eq!(m.seq, 12);
                assert_eq!(m.sender, "42");
                assert_eq!(m.ts, 1_700_000_000_123);
                assert_eq!(m.kind, "");
                assert!(!m.body.is_empty());
            }
            "history_result" => {
                let m = assert_roundtrip(name, bytes, proto::HistoryResult::decode, |m| m.encode());
                assert_eq!(m.msgs.len(), 2);
                assert_eq!(m.msgs[0].seq, 2);
                assert_eq!(m.msgs[1].kind, "conv_event");
                assert!(m.has_more);
            }
            "ping" => assert!(bytes.is_empty(), "ping 是没有 payload 的空字节"),
            other => panic!("unexpected message {other}"),
        }
    }
    assert_eq!(seen, 9, "messages.txt 少了条目");
}

#[test]
fn unknown_fields_are_skipped() {
    // 前向兼容:服务端加字段后,旧客户端必须能解出已知字段并忽略未知字段。
    let mut bytes = proto::AuthOK { uid: 7 }.encode();
    // field 9, wire type 2(长度分隔):tag = (9<<3)|2 = 74 = 0x4a
    bytes.extend_from_slice(&[0x4a, 0x03, b'a', b'b', b'c']);
    let m = proto::AuthOK::decode(&bytes).expect("decode with unknown field");
    assert_eq!(m.uid, 7);
}
