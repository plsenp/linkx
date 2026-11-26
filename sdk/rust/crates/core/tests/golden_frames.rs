//! 与服务端(gwx codec)生成的黄金帧逐字节对拍。
//!
//! 这份文件是三个实现(Go 网关、Rust core、wasm)的唯一字节基准;
//! 任何一侧改了编码逻辑,这里会先红。
//!
//! 放在 `tests/` 而不是 `src/` 的原因:可移植性守门会 grep `src/` 禁止
//! `std::fs`;测试读文件是允许的,不能被算进平台依赖。

use std::path::Path;

use linkx_core::{Codec, Frame};

fn spec_path() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../spec/frames.txt")
}

fn parse_hex(s: &str) -> Option<Vec<u8>> {
    if s == "-" {
        return Some(Vec::new());
    }
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let hi = (bytes[i] as char).to_digit(16)? as u8;
        let lo = (bytes[i + 1] as char).to_digit(16)? as u8;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Some(out)
}

#[test]
fn golden_frames_match_go() {
    let text = std::fs::read_to_string(spec_path()).expect("read sdk/spec/frames.txt");
    let codec = Codec::gateway();
    let mut count = 0;
    for (lineno, line) in text.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let fields: Vec<&str> = line.split_whitespace().collect();
        assert_eq!(fields.len(), 7, "line {}: want 7 fields", lineno + 1);
        let name = fields[0];
        assert_eq!(fields[1], "2", "{name}: spec must be v2");
        let cmd: u16 = fields[2].parse().expect("cmd");
        let seq: u32 = fields[3].parse().expect("seq");
        let ext = parse_hex(fields[4]).expect("ext hex");
        let payload = parse_hex(fields[5]).expect("payload hex");
        let frame = parse_hex(fields[6]).expect("frame hex");

        let (got, used) = codec
            .decode(&frame)
            .unwrap_or_else(|e| panic!("{name}: decode: {e}"));
        assert_eq!(used, frame.len(), "{name}: consumed");
        assert_eq!(got.cmd, cmd, "{name}: cmd");
        assert_eq!(got.seq, seq, "{name}: seq");
        assert_eq!(got.ext, ext, "{name}: ext");
        assert_eq!(got.payload, payload, "{name}: payload");

        let enc = codec
            .encode(&got)
            .unwrap_or_else(|e| panic!("{name}: encode: {e}"));
        assert_eq!(enc, frame, "{name}: re-encode mismatch");
        count += 1;
    }
    assert!(count >= 10, "spec looks truncated: {count} vectors");
}

/// 顺带钉住"编码器输出 = 解码器输入"的帧形状(空 ext/payload 也要有 11B 头)。
#[test]
fn empty_frame_shape() {
    let codec = Codec::gateway();
    let enc = codec.encode(&Frame::new(1, 0, Vec::new())).expect("encode");
    assert_eq!(enc.len(), 11);
    assert_eq!(&enc[..4], &7u32.to_be_bytes());
    let (f, used) = codec.decode(&enc).expect("decode");
    assert_eq!(used, 11);
    assert_eq!(f.cmd, 1);
    assert_eq!(f.seq, 0);
    assert!(f.ext.is_empty());
    assert!(f.payload.is_empty());
}
