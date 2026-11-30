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
                if self.pos > self.buf.len() {
                    Err(ProtoError::Truncated)
                } else {
                    Ok(())
                }
            }
            2 => self.bytes().map(|_| ()),
            5 => {
                self.pos += 4;
                if self.pos > self.buf.len() {
                    Err(ProtoError::Truncated)
                } else {
                    Ok(())
                }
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

/// `linkx.gateway.v1.RevokeRequest`。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RevokeRequest {
    pub conv: String,
    pub cmid: String,
    pub target_seq: i64,
}

impl RevokeRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_string(&mut out, 2, &self.cmid);
        put_varint_field(&mut out, 3, self.target_seq as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.conv = r.string()?,
                (2, 2) => m.cmid = r.string()?,
                (3, 0) => m.target_seq = r.varint()? as i64,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// `linkx.gateway.v1.RevokeAck`。
///
/// 只有 cmid 与「这条撤回记录自己的 seq」:被撤回的 target_seq 要客户端
/// 自己按 cmid 关联回来(网关不知道也不必回显它)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RevokeAck {
    pub cmid: String,
    pub seq: i64,
    pub dup: bool,
}

impl RevokeAck {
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

/// `linkx.gateway.v1.HistoryRequest`(客户端补拉历史用)。
///
/// 注意:这是**网关**的 HistoryRequest,不是 `linkx.history.v1.ListRequest`:
/// 网关是 conv=1, direction=2, seq=3, limit=4(uid 由连接取);
/// gRPC ListRequest 是 uid=1, conv=2, direction=3, seq=4, limit=5。
/// 两者字段号不同,发错会让网关看到空 conv(线上表现为 `conv is required`)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistoryRequest {
    pub conv: String,
    pub direction: i32,
    pub seq: i64,
    pub limit: i32,
}

impl HistoryRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_varint_field(&mut out, 2, self.direction as u64);
        put_varint_field(&mut out, 3, self.seq as u64);
        put_varint_field(&mut out, 4, self.limit as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.conv = r.string()?,
                (2, 0) => m.direction = r.varint()? as i32,
                (3, 0) => m.seq = r.varint()? as i64,
                (4, 0) => m.limit = r.varint()? as i32,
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
    /// 0=没有更早,1=更早在对象存储(需要导出),2=已过期。
    pub older: i32,
    /// FORWARD 锚点落在冷区时为 true(这批数据中间有空洞,先别用)。
    pub gap_in_cold: bool,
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
        put_varint_field(&mut out, 3, self.older as u64);
        put_varint_field(&mut out, 4, self.gap_in_cold as u64);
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
                (3, 0) => m.older = r.varint()? as i32,
                (4, 0) => m.gap_in_cold = r.varint()? != 0,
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

// ===========================================================================
// 客户端主动查询/操作的消息(2026-11-26 追加)
//
// 字段号与 proto/linkx/gateway/v1/gateway.proto 严格一致。这里只覆盖内核
// 需要的子集:查询结果里客户端暂时用不上的字段一律 skip。
// ===========================================================================

/// read 已读上报(CMD_READ)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadRequest {
    pub conv: String,
    pub seq: i64,
}

impl ReadRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_varint_field(&mut out, 2, self.seq as u64);
        out
    }
}

/// read 已读查询(CMD_READ_QUERY)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadQuery {
    pub conv: String,
    pub uids: Vec<i64>,
}

impl ReadQuery {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        if !self.uids.is_empty() {
            let mut packed = Vec::new();
            for v in &self.uids {
                put_varint(&mut packed, *v as u64);
            }
            put_tag(&mut out, 2, 2);
            put_varint(&mut out, packed.len() as u64);
            out.extend_from_slice(&packed);
        }
        out
    }
}

/// read 已读回执(gateway push `kind="read"` 的 body)。
///
/// `uid` 是读到的人;收件人由推送层从 conv_id 解析,不在 body 里。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadReceipt {
    pub conv: String,
    pub uid: i64,
    pub seq: i64,
    pub ts: i64,
}

impl ReadReceipt {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_varint_field(&mut out, 2, self.uid as u64);
        put_varint_field(&mut out, 3, self.seq as u64);
        put_varint_field(&mut out, 4, self.ts as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.conv = r.string()?,
                (2, 0) => m.uid = r.varint()? as i64,
                (3, 0) => m.seq = r.varint()? as i64,
                (4, 0) => m.ts = r.varint()? as i64,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// read 已读位置(ReadService.ReadState)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadState {
    pub uid: i64,
    pub last_seq: i64,
}

/// read 已读上报结果(CMD_READ_ACK)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadAck {
    pub conv: String,
    pub last_seq: i64,
}

impl ReadAck {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_varint_field(&mut out, 2, self.last_seq as u64);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => m.conv = r.string()?,
                (2, 0) => m.last_seq = r.varint()? as i64,
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// read 已读查询结果(CMD_READ_QUERY_RESULT)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadQueryResult {
    pub reads: Vec<ReadState>,
}

impl ReadQueryResult {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for r in &self.reads {
            let mut b = Vec::new();
            put_varint_field(&mut b, 1, r.uid as u64);
            put_varint_field(&mut b, 2, r.last_seq as u64);
            put_bytes(&mut out, 1, &b);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => {
                    let raw = r.bytes()?;
                    let mut rs = ReadState::default();
                    let mut rr = Reader::new(raw);
                    while let Some((t, w)) = rr.tag()? {
                        match (t, w) {
                            (1, 0) => rs.uid = rr.varint()? as i64,
                            (2, 0) => rs.last_seq = rr.varint()? as i64,
                            _ => rr.skip(w)?,
                        }
                    }
                    m.reads.push(rs);
                }
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// read 会话列表的一行。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Dialog {
    pub conv: String,
    pub last_seq: i64,
    pub last_read_seq: i64,
    pub unread: i32,
    pub name: String,
    pub avatar: String,
    pub member_count: i32,
    pub owner_uid: i64,
}

/// read 会话列表(CMD_DIALOGS_RESULT)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DialogsResult {
    pub dialogs: Vec<Dialog>,
}

impl DialogsResult {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for d in &self.dialogs {
            let mut b = Vec::new();
            put_string(&mut b, 1, &d.conv);
            put_varint_field(&mut b, 2, d.last_seq as u64);
            put_varint_field(&mut b, 3, d.last_read_seq as u64);
            put_varint_field(&mut b, 4, d.unread as u64);
            put_string(&mut b, 5, &d.name);
            put_string(&mut b, 6, &d.avatar);
            put_varint_field(&mut b, 7, d.member_count as u64);
            put_varint_field(&mut b, 8, d.owner_uid as u64);
            put_bytes(&mut out, 1, &b);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => {
                    let raw = r.bytes()?;
                    let mut d = Dialog::default();
                    let mut rr = Reader::new(raw);
                    while let Some((t, w)) = rr.tag()? {
                        match (t, w) {
                            (1, 2) => d.conv = rr.string()?,
                            (2, 0) => d.last_seq = rr.varint()? as i64,
                            (3, 0) => d.last_read_seq = rr.varint()? as i64,
                            (4, 0) => d.unread = rr.varint()? as i32,
                            (5, 2) => d.name = rr.string()?,
                            (6, 2) => d.avatar = rr.string()?,
                            (7, 0) => d.member_count = rr.varint()? as i32,
                            (8, 0) => d.owner_uid = rr.varint()? as i64,
                            _ => rr.skip(w)?,
                        }
                    }
                    m.dialogs.push(d);
                }
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// conv 群成员列表请求(CMD_CONV_MEMBERS)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvMembersRequest {
    pub conv: String,
    pub include_left: bool,
}

impl ConvMembersRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_varint_field(&mut out, 2, self.include_left as u64);
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvMember {
    pub uid: i64,
    pub role: i32,
    pub state: i32,
    pub muted_until: i64,
    pub joined_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvInfo {
    pub conv: String,
    pub name: String,
    pub avatar: String,
    pub announcement: String,
    pub owner_uid: i64,
    pub member_count: i32,
    pub created_ms: i64,
}

/// conv 群成员列表结果(CMD_CONV_MEMBERS_RESULT)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvMembersResult {
    pub members: Vec<ConvMember>,
    pub info: Option<ConvInfo>,
}

impl ConvMembersResult {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for m in &self.members {
            let mut b = Vec::new();
            put_varint_field(&mut b, 1, m.uid as u64);
            put_varint_field(&mut b, 2, m.role as u64);
            put_varint_field(&mut b, 3, m.state as u64);
            put_varint_field(&mut b, 4, m.muted_until as u64);
            put_varint_field(&mut b, 5, m.joined_ms as u64);
            put_bytes(&mut out, 1, &b);
        }
        if let Some(i) = &self.info {
            let mut b = Vec::new();
            put_string(&mut b, 1, &i.conv);
            put_string(&mut b, 2, &i.name);
            put_string(&mut b, 3, &i.avatar);
            put_string(&mut b, 4, &i.announcement);
            put_varint_field(&mut b, 5, i.owner_uid as u64);
            put_varint_field(&mut b, 6, i.member_count as u64);
            put_varint_field(&mut b, 7, i.created_ms as u64);
            put_bytes(&mut out, 2, &b);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => {
                    let raw = r.bytes()?;
                    let mut mem = ConvMember::default();
                    let mut rr = Reader::new(raw);
                    while let Some((t, w)) = rr.tag()? {
                        match (t, w) {
                            (1, 0) => mem.uid = rr.varint()? as i64,
                            (2, 0) => mem.role = rr.varint()? as i32,
                            (3, 0) => mem.state = rr.varint()? as i32,
                            (4, 0) => mem.muted_until = rr.varint()? as i64,
                            (5, 0) => mem.joined_ms = rr.varint()? as i64,
                            _ => rr.skip(w)?,
                        }
                    }
                    m.members.push(mem);
                }
                (2, 2) => {
                    let raw = r.bytes()?;
                    let mut info = ConvInfo::default();
                    let mut rr = Reader::new(raw);
                    while let Some((t, w)) = rr.tag()? {
                        match (t, w) {
                            (1, 2) => info.conv = rr.string()?,
                            (2, 2) => info.name = rr.string()?,
                            (3, 2) => info.avatar = rr.string()?,
                            (4, 2) => info.announcement = rr.string()?,
                            (5, 0) => info.owner_uid = rr.varint()? as i64,
                            (6, 0) => info.member_count = rr.varint()? as i32,
                            (7, 0) => info.created_ms = rr.varint()? as i64,
                            _ => rr.skip(w)?,
                        }
                    }
                    m.info = Some(info);
                }
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// profile 批量查询请求(CMD_PROFILES)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProfilesRequest {
    pub uids: Vec<i64>,
}

impl ProfilesRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        if !self.uids.is_empty() {
            let mut packed = Vec::new();
            for v in &self.uids {
                put_varint(&mut packed, *v as u64);
            }
            put_tag(&mut out, 1, 2);
            put_varint(&mut out, packed.len() as u64);
            out.extend_from_slice(&packed);
        }
        out
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Profile {
    pub uid: i64,
    pub name: String,
    pub avatar: String,
    pub updated_ms: i64,
}

/// profile 批量查询结果(CMD_PROFILES_RESULT)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProfilesResult {
    pub profiles: Vec<Profile>,
}

impl ProfilesResult {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for p in &self.profiles {
            let mut b = Vec::new();
            put_varint_field(&mut b, 1, p.uid as u64);
            put_string(&mut b, 2, &p.name);
            put_string(&mut b, 3, &p.avatar);
            put_varint_field(&mut b, 4, p.updated_ms as u64);
            put_bytes(&mut out, 1, &b);
        }
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let mut m = Self::default();
        let mut r = Reader::new(buf);
        while let Some((tag, wt)) = r.tag()? {
            match (tag, wt) {
                (1, 2) => {
                    let raw = r.bytes()?;
                    let mut p = Profile::default();
                    let mut rr = Reader::new(raw);
                    while let Some((t, w)) = rr.tag()? {
                        match (t, w) {
                            (1, 0) => p.uid = rr.varint()? as i64,
                            (2, 2) => p.name = rr.string()?,
                            (3, 2) => p.avatar = rr.string()?,
                            (4, 0) => p.updated_ms = rr.varint()? as i64,
                            _ => rr.skip(w)?,
                        }
                    }
                    m.profiles.push(p);
                }
                _ => r.skip(wt)?,
            }
        }
        Ok(m)
    }
}

/// 冷数据导出建任务(CMD_HISTORY_EXPORT_CREATE)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExportCreateRequest {
    pub conv: String,
    pub direction: i32,
    pub seq: i64,
    pub limit: i32,
}

impl ExportCreateRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.conv);
        put_varint_field(&mut out, 2, self.direction as u64);
        put_varint_field(&mut out, 3, self.seq as u64);
        put_varint_field(&mut out, 4, self.limit as u64);
        out
    }
}

/// 冷数据导出轮询(CMD_HISTORY_EXPORT_GET)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExportGetRequest {
    pub task_id: String,
    /// 任务已就绪且下载令牌过期时,让服务端重签。
    pub refresh: bool,
}

impl ExportGetRequest {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_string(&mut out, 1, &self.task_id);
        if self.refresh {
            put_varint_field(&mut out, 2, 1);
        }
        out
    }
}
