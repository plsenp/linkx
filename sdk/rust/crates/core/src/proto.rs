//! 最小 protobuf 适配层:只覆盖内核当前需要的 gateway 消息。
//!
//! 为什么手写而不是 prost 生成:
//!   - core 需要保持零构建期依赖(离线/交叉编译友好),手写 7 条消息只有 ~200 行;
//!   - 正确性不靠"相信生成器",而靠与 Go 服务端字节对拍:`sdk/spec/messages.txt`
//!     里的 hex 由 Go 的 proto.Marshal 生成,Rust 必须 decode/encode 出同一份字节。
//!
//! P3 接入更多消息(History/Read/Conv)时,再评估换 prost 生成;届时对拍文件不变。

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtoError {
    Truncated,
    BadWireType(u8),
    BadUtf8,
    Overflow,
}

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Truncated => write!(f, "protobuf: truncated"),
            Self::BadWireType(w) => write!(f, "protobuf: bad wire type {w}"),
            Self::BadUtf8 => write!(f, "protobuf: invalid utf-8"),
            Self::Overflow => write!(f, "protobuf: varint overflow"),
        }
    }
}

impl std::error::Error for ProtoError {}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    fn varint(&mut self) -> Result<u64, ProtoError> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let b = *self.buf.get(self.pos).ok_or(ProtoError::Truncated)?;
            self.pos += 1;
            value |= ((b & 0x7f) as u64) << shift;
            if b & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(ProtoError::Overflow)
    }

    fn bytes(&mut self) -> Result<&'a [u8], ProtoError> {
        let len = self.varint()? as usize;
        let end = self.pos.checked_add(len).ok_or(ProtoError::Truncated)?;
        let out = self.buf.get(self.pos..end).ok_or(ProtoError::Truncated)?;
        self.pos = end;
        Ok(out)
    }

    fn string(&mut self) -> Result<String, ProtoError> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| ProtoError::BadUtf8)
    }

    fn tag(&mut self) -> Result<Option<(u32, u8)>, ProtoError> {
        if self.pos >= self.buf.len() {
            return Ok(None);
        }
        let key = self.varint()?;
        Ok(Some(((key >> 3) as u32, (key & 7) as u8)))
    }

    fn skip(&mut self, wire_type: u8) -> Result<(), ProtoError> {
        match wire_type {
            0 => self.varint().map(|_| ()),
            1 => {
                self.pos += 8;
                if self.pos > self.buf.len() { Err(ProtoError::Truncated) } else { Ok(()) }
            }
            2 => self.bytes().map(|_| ()),
            5 => {
                self.pos += 4;
                if self.pos > self.buf.len() { Err(ProtoError::Truncated) } else { Ok(()) }
            }
            other => Err(ProtoError::BadWireType(other)),
        }
    }
}

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_tag(out: &mut Vec<u8>, field: u32, wire_type: u8) {
    put_varint(out, ((field << 3) | wire_type as u32) as u64);
}

fn put_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    put_tag(out, field, 2);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn put_string(out: &mut Vec<u8>, field: u32, s: &str) {
    put_bytes(out, field, s.as_bytes());
}

fn put_varint_field(out: &mut Vec<u8>, field: u32, v: u64) {
    if v != 0 {
        put_tag(out, field, 0);
        put_varint(out, v);
    }
}

/// `linkx.gateway.v1.AuthRequest`(字段子集)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthRequest {
    pub token: String,
    pub device: String,
    pub proto: u32,
}

impl AuthRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.token);
        put_string(&mut out, 2, &self.device);
        put_varint_field(&mut out, 3, self.proto as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.token = r.string()?,
                (2, 2) => m.device = r.string()?,
                (3, 0) => m.proto = r.varint()? as u32,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.gateway.v1.AuthOK`(字段子集)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct AuthOK {
    pub uid: i64,
}

impl AuthOK {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_varint_field(&mut out, 1, self.uid as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 0) => m.uid = r.varint()? as i64,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.gateway.v1.SendRequest`。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SendRequest {
    pub conv: String,
    pub cmid: String,
    pub body: Vec<u8>,
}

impl SendRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_string(&mut out, 2, &self.cmid);
        put_bytes(&mut out, 3, &self.body);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.conv = r.string()?,
                (2, 2) => m.cmid = r.string()?,
                (3, 2) => m.body = r.bytes()?.to_vec(),
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.gateway.v1.SendAck`。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SendAck {
    pub cmid: String,
    pub seq: i64,
    pub dup: bool,
}

impl SendAck {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.cmid);
        put_varint_field(&mut out, 2, self.seq as u64);
        put_varint_field(&mut out, 3, self.dup as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.cmid = r.string()?,
                (2, 0) => m.seq = r.varint()? as i64,
                (3, 0) => m.dup = r.varint()? != 0,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.history.v1.ListRequest`(客户端补拉历史用;字段与协议一致)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistoryRequest {
    pub uid: i64,
    pub conv: String,
    pub direction: i32,
    pub seq: i64,
    pub limit: i32,
}

impl HistoryRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_varint_field(&mut out, 1, self.uid as u64);
        put_string(&mut out, 2, &self.conv);
        put_varint_field(&mut out, 3, self.direction as u64);
        put_varint_field(&mut out, 4, self.seq as u64);
        put_varint_field(&mut out, 5, self.limit as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 0) => m.uid = r.varint()? as i64,
                (2, 2) => m.conv = r.string()?,
                (3, 0) => m.direction = r.varint()? as i32,
                (4, 0) => m.seq = r.varint()? as i64,
                (5, 0) => m.limit = r.varint()? as i32,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.msg.v1.Revoke`(kind="revoke" 的 body)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Revoke {
    pub target_seq: i64,
    pub target_sender: i64,
}

impl Revoke {
    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 0) => m.target_seq = r.varint()? as i64,
                (2, 0) => m.target_sender = r.varint()? as i64,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.history.v1.Message`(历史页里的一条)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistoryMessage {
    pub seq: i64,
    pub sender: i64,
    pub kind: String,
    pub body: Vec<u8>,
    pub ts: i64,
}

/// `linkx.history.v1.ListResponse` 的客户端关切字段(msgs/has_more)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistoryResult {
    pub msgs: Vec<HistoryMessage>,
    pub has_more: bool,
}

impl HistoryResult {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for m in &self.msgs {
            let mut body = Vec::new();
            put_varint_field(&mut body, 1, m.seq as u64);
            put_varint_field(&mut body, 2, m.sender as u64);
            put_string(&mut body, 3, &m.kind);
            put_bytes(&mut body, 4, &m.body);
            put_varint_field(&mut body, 5, m.ts as u64);
            put_bytes(&mut out, 1, &body);
        }
        put_varint_field(&mut out, 2, self.has_more as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => {
                    let raw = r.bytes()?;
                    m.msgs.push(decode_history_message(raw)?);
                }
                (2, 0) => m.has_more = r.varint()? != 0,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

fn decode_history_message(buf: &[u8]) -> Result<HistoryMessage, ProtoError> {
    let mut m = HistoryMessage::default();
    let mut r = Reader::new(buf);
    while let Some((tag, wt)) = r.tag()? {
        match (tag, wt) {
            (1, 0) => m.seq = r.varint()? as i64,
            (2, 0) => m.sender = r.varint()? as i64,
            (3, 2) => m.kind = r.string()?,
            (4, 2) => m.body = r.bytes()?.to_vec(),
            (5, 0) => m.ts = r.varint()? as i64,
            _ => r.skip(wt)?,
        }
    }
    Ok(m)
}

/// `linkx.gateway.v1.Error`(code 保留枚举数值)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Error {
    pub code: i32,
    pub msg: String,
}

impl Error {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_varint_field(&mut out, 1, self.code as u64);
        put_string(&mut out, 2, &self.msg);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 0) => m.code = r.varint()? as i32,
                (2, 2) => m.msg = r.string()?,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.gateway.v1.Kick`。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Kick {
    pub reason: String,
}

impl Kick {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.reason);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.reason = r.string()?,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.gateway.v1.Push`(body 是不透明字节,由业务层按 kind 解)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Push {
    pub conv: String,
    pub seq: i64,
    pub body: Vec<u8>,
    pub sender: String,
    pub ts: i64,
    pub kind: String,
}

impl Push {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_varint_field(&mut out, 2, self.seq as u64);
        put_bytes(&mut out, 3, &self.body);
        put_string(&mut out, 4, &self.sender);
        put_varint_field(&mut out, 5, self.ts as u64);
        put_string(&mut out, 6, &self.kind);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.conv = r.string()?,
                (2, 0) => m.seq = r.varint()? as i64,
                (3, 2) => m.body = r.bytes()?.to_vec(),
                (4, 2) => m.sender = r.string()?,
                (5, 0) => m.ts = r.varint()? as i64,
                (6, 2) => m.kind = r.string()?,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}
