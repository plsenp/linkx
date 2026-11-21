//! P0 spike:把 core 的分帧能力暴露成两个"字节函数"的形状,
//! 用来测量 wasm 体积(含 wasm-bindgen 胶水)。P5 的正式 wasm 壳会照这个形状做。

use wasm_bindgen::prelude::*;

/// 编码一帧,返回线上字节。
#[wasm_bindgen]
pub fn encode_frame(cmd: u16, seq: u32, payload: &[u8]) -> Vec<u8> {
    linkx_core::Codec::gateway()
        .encode(&linkx_core::Frame::new(cmd, seq, payload.to_vec()))
        .expect("valid frame")
}

/// 解码一帧,返回 [consume_len_le_u32][cmd_le_u16][seq_le_u32][payload...]。
#[wasm_bindgen]
pub fn decode_frame(buf: &[u8]) -> Vec<u8> {
    let (f, used) = linkx_core::Codec::gateway()
        .decode(buf)
        .expect("valid frame");
    let mut out = Vec::with_capacity(10 + f.payload.len());
    out.extend_from_slice(&(used as u32).to_le_bytes());
    out.extend_from_slice(&f.cmd.to_le_bytes());
    out.extend_from_slice(&f.seq.to_le_bytes());
    out.extend_from_slice(&f.payload);
    out
}
