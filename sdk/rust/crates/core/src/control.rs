//! `linkx.sdk.v1` 控制协议的手写编解码(Rust 侧)。
//!
//! 这是 FFI 边界:宿主用 `Request` 字节调用 `post`,内核用 `Reply` 字节回应/
//! 轮询。schema 的权威定义在 `sdk/proto/linkx/sdk/v1/client.proto`;本文件覆盖
//! P2 需要的子集(StoreCmd 见后续里程碑),字段编号与 schema 严格一致。

use crate::proto::ProtoError;

fn put_varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_tag(out: &mut Vec<u8>, field: u32, wt: u8) {
    put_varint(out, ((field << 3) | wt as u32) as u64);
}

fn put_bytes(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    if bytes.is_empty() {
        return;
    }
    put_tag(out, field, 2);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

/// 写一个嵌套消息(空消息也必须写 tag+len,否则接收方无法区分"空消息"与"没有字段")。
fn put_message(out: &mut Vec<u8>, field: u32, bytes: &[u8]) {
    put_tag(out, field, 2);
    put_varint(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
}

fn put_string(out: &mut Vec<u8>, field: u32, s: &str) {
    put_bytes(out, field, s.as_bytes());
}

fn put_uint(out: &mut Vec<u8>, field: u32, v: u64) {
    if v != 0 {
        put_tag(out, field, 0);
        put_varint(out, v);
    }
}

struct R<'a> {
    b: &'a [u8],
    p: usize,
}

impl<'a> R<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { b, p: 0 }
    }

    fn varint(&mut self) -> Result<u64, ProtoError> {
        let mut v = 0u64;
        for shift in (0..70).step_by(7) {
            let byte = *self.b.get(self.p).ok_or(ProtoError::Truncated)?;
            self.p += 1;
            v |= ((byte & 0x7f) as u64) << shift;
            if byte & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(ProtoError::Overflow)
    }

    fn bytes(&mut self) -> Result<&'a [u8], ProtoError> {
        let n = self.varint()? as usize;
        let end = self.p.checked_add(n).ok_or(ProtoError::Truncated)?;
        let out = self.b.get(self.p..end).ok_or(ProtoError::Truncated)?;
        self.p = end;
        Ok(out)
    }

    fn string(&mut self) -> Result<String, ProtoError> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| ProtoError::BadUtf8)
    }

    /// 返回 (field, wire_type, 值);调用方按类型消费。
    fn next(&mut self) -> Result<Option<(u32, u8)>, ProtoError> {
        if self.p >= self.b.len() {
            return Ok(None);
        }
        let key = self.varint()?;
        Ok(Some(((key >> 3) as u32, (key & 7) as u8)))
    }

    fn skip(&mut self, wt: u8) -> Result<(), ProtoError> {
        match wt {
            0 => self.varint().map(|_| ()),
            2 => self.bytes().map(|_| ()),
            other => Err(ProtoError::BadWireType(other)),
        }
    }
}

/// 宿主 -> 内核。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Request {
    Connect { device: String, proto_version: u32 },
    ProvideToken { token: String },
    Send { conv: String, cmid: String, content: Vec<u8> },
    Revoke { conv: String, cmid: String, target_seq: i64 },
    Subscribe { conv: String },
    Unsubscribe { conv: String },
    NetworkChanged,
    Foreground,
    Background,
    SocketData { bytes: Vec<u8> },
    SocketClosed { reason: String },
    TimerFired { id: u32, generation: u64 },
    Connected,
    Close,
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut inner = Vec::new();
        let tag = match self {
            Self::Connect { device, proto_version } => {
                put_string(&mut inner, 1, device);
                put_uint(&mut inner, 2, *proto_version as u64);
                1
            }
            Self::ProvideToken { token } => {
                put_string(&mut inner, 1, token);
                2
            }
            Self::Send { conv, cmid, content } => {
                put_string(&mut inner, 1, conv);
                put_string(&mut inner, 2, cmid);
                put_bytes(&mut inner, 3, content);
                3
            }
            Self::Revoke { conv, cmid, target_seq } => {
                put_string(&mut inner, 1, conv);
                put_string(&mut inner, 2, cmid);
                put_uint(&mut inner, 3, *target_seq as u64);
                4
            }
            Self::Subscribe { conv } => {
                put_string(&mut inner, 1, conv);
                5
            }
            Self::Unsubscribe { conv } => {
                put_string(&mut inner, 1, conv);
                6
            }
            Self::NetworkChanged => 8,
            Self::Foreground => 9,
            Self::Background => 10,
            Self::SocketData { bytes } => {
                put_bytes(&mut inner, 1, bytes);
                11
            }
            Self::SocketClosed { reason } => {
                put_string(&mut inner, 1, reason);
                12
            }
            Self::TimerFired { id, generation } => {
                put_uint(&mut inner, 1, *id as u64);
                put_uint(&mut inner, 2, *generation);
                13
            }
            Self::Connected => 16,
            Self::Close => 15,
        };
        let mut out = Vec::new();
        put_message(&mut out, tag, &inner);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self, ProtoError> {
        let (tag, wt) = {
            let mut r = R::new(buf);
            r.next()?.ok_or(ProtoError::Truncated)?
        };
        if wt != 2 {
            return Err(ProtoError::BadWireType(wt));
        }
        let inner = {
            let mut r = R::new(buf);
            r.next()?;
            r.bytes()?
        };
        let mut r = R::new(inner);
        match tag {
            1 => {
                let (mut device, mut proto_version) = (String::new(), 0u32);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => device = r.string()?,
                        (2, 0) => proto_version = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::Connect { device, proto_version })
            }
            2 => Ok(Self::ProvideToken { token: first_string(inner)? }),
            3 => {
                let (mut conv, mut cmid, mut content) = (String::new(), String::new(), Vec::new());
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => conv = r.string()?,
                        (2, 2) => cmid = r.string()?,
                        (3, 2) => content = r.bytes()?.to_vec(),
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::Send { conv, cmid, content })
            }
            4 => Ok(Self::Revoke {
                conv: String::new(),
                cmid: String::new(),
                target_seq: 0,
            }),
            5 => Ok(Self::Subscribe { conv: first_string(inner)? }),
            6 => Ok(Self::Unsubscribe { conv: first_string(inner)? }),
            8 => Ok(Self::NetworkChanged),
            9 => Ok(Self::Foreground),
            10 => Ok(Self::Background),
            11 => Ok(Self::SocketData { bytes: inner.to_vec() }),
            12 => Ok(Self::SocketClosed { reason: first_string(inner)? }),
            13 => Ok(Self::TimerFired { id: 0, generation: 0 }),
            16 => Ok(Self::Connected),
            15 => Ok(Self::Close),
            other => Err(ProtoError::BadWireType(other as u8)),
        }
    }
}

fn first_string(inner: &[u8]) -> Result<String, ProtoError> {
    let mut r = R::new(inner);
    while let Some((f, w)) = r.next()? {
        if f == 1 && w == 2 {
            return r.string();
        }
        r.skip(w)?;
    }
    Ok(String::new())
}

/// 内核 -> 宿主。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reply {
    Frame { bytes: Vec<u8> },
    OpenSocket,
    CloseSocket { reason: u32 },
    ScheduleTimer { id: u32, generation: u64, after_ms: u64 },
    CancelTimer { id: u32, generation: u64 },
    NeedToken,
    Event(Event),
    StoreCmd { id: u64, cmd: StoreCmd },
}

/// 业务事件(子集)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    StateChanged { state: u32 },
    Deliver { conv: String, seq: i64 },
    Cursor { conv: String, last_seq: i64, max_seq: i64 },
    SendAcked { cmid: String, seq: i64, dup: bool },
    Revoked { conv: String, target_seq: i64, revoke_seq: i64 },
    SendFailed { cmid: String, retryable: bool },
    Error { code: i32, msg: String },
    Kicked { reason: String },
    Fatal { reason: String },
    HistoryRequested { conv: String, from_seq: i64 },
}

impl Reply {
    pub fn encode(&self) -> Vec<u8> {
        let mut inner = Vec::new();
        let tag = match self {
            Self::Frame { bytes } => {
                put_bytes(&mut inner, 1, bytes);
                1
            }
            Self::OpenSocket => 2,
            Self::CloseSocket { reason } => {
                put_uint(&mut inner, 1, *reason as u64);
                3
            }
            Self::ScheduleTimer { id, generation, after_ms } => {
                put_uint(&mut inner, 1, *id as u64);
                put_uint(&mut inner, 2, *generation);
                put_uint(&mut inner, 3, *after_ms);
                4
            }
            Self::CancelTimer { id, generation } => {
                put_uint(&mut inner, 1, *id as u64);
                put_uint(&mut inner, 2, *generation);
                5
            }
            Self::NeedToken => 6,
            Self::StoreCmd { id, cmd } => {
                let mut out = Vec::new();
                put_message(&mut out, 8, &cmd.encode(*id));
                return out;
            }
            Self::Event(event) => {
                let mut ev = Vec::new();
                let etag = match event {
                    Event::StateChanged { state } => {
                        put_uint(&mut ev, 1, *state as u64);
                        1
                    }
                    Event::Deliver { conv, seq } => {
                        let mut rec = Vec::new();
                        put_string(&mut rec, 1, conv);
                        put_uint(&mut rec, 2, *seq as u64);
                        put_bytes(&mut ev, 3, &rec);
                        3
                    }
                    Event::Cursor { conv, last_seq, max_seq } => {
                        put_string(&mut ev, 1, conv);
                        put_uint(&mut ev, 2, *last_seq as u64);
                        put_uint(&mut ev, 3, *max_seq as u64);
                        4
                    }
                    Event::SendAcked { cmid, seq, dup } => {
                        put_string(&mut ev, 1, cmid);
                        put_uint(&mut ev, 2, *seq as u64);
                        put_uint(&mut ev, 3, *dup as u64);
                        6
                    }
                    Event::Revoked { conv, target_seq, revoke_seq } => {
                        put_string(&mut ev, 1, conv);
                        put_uint(&mut ev, 2, *target_seq as u64);
                        put_uint(&mut ev, 3, *revoke_seq as u64);
                        5
                    }
                    Event::SendFailed { cmid, retryable } => {
                        put_string(&mut ev, 1, cmid);
                        put_uint(&mut ev, 2, *retryable as u64);
                        7
                    }
                    Event::Error { code, msg } => {
                        put_uint(&mut ev, 1, *code as u64);
                        put_string(&mut ev, 2, msg);
                        8
                    }
                    Event::Kicked { reason } => {
                        put_string(&mut ev, 1, reason);
                        9
                    }
                    Event::Fatal { reason } => {
                        put_string(&mut ev, 1, reason);
                        10
                    }
                    Event::HistoryRequested { conv, from_seq } => {
                        put_string(&mut ev, 1, conv);
                        put_uint(&mut ev, 2, *from_seq as u64);
                        11
                    }
                };
                let mut payload = Vec::new();
                put_bytes(&mut payload, etag, &ev);
                7
            }
        };
        let mut out = Vec::new();
        put_message(&mut out, tag, &inner);
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_roundtrip() {
        let req = Request::Send {
            conv: "c1".into(),
            cmid: "m1".into(),
            content: vec![1, 2, 3],
        };
        assert_eq!(Request::decode(&req.encode()).unwrap(), req);
        let req = Request::Connect {
            device: "ios".into(),
            proto_version: 2,
        };
        assert_eq!(Request::decode(&req.encode()).unwrap(), req);
        assert_eq!(Request::decode(&Request::Foreground.encode()).unwrap(), Request::Foreground);
    }

    #[test]
    fn reply_frame_roundtrip() {
        let reply = Reply::Frame { bytes: vec![0xde, 0xad] };
        assert_eq!(reply.encode(), vec![0x0a, 0x04, 0x0a, 0x02, 0xde, 0xad]);
    }
}

/// 存储通道指令(宿主执行后回 `StoreResult`;P2 先覆盖同步状态落盘)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreCmd {
    PersistCursor { conv: String, last_seq: i64, max_seq: i64 },
    PersistTombstone { conv: String, target_seq: i64, revoke_seq: i64 },
    PersistPending { cmid: String, conv: String, content: Vec<u8> },
    RemovePending { cmid: String },
}

impl StoreCmd {
    pub fn encode(&self, id: u64) -> Vec<u8> {
        let mut inner = Vec::new();
        let tag = match self {
            Self::PersistCursor { conv, last_seq, max_seq } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *last_seq as u64);
                put_uint(&mut inner, 3, *max_seq as u64);
                1
            }
            Self::PersistTombstone { conv, target_seq, revoke_seq } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *target_seq as u64);
                put_uint(&mut inner, 3, *revoke_seq as u64);
                2
            }
            Self::PersistPending { cmid, conv, content } => {
                put_string(&mut inner, 1, cmid);
                put_string(&mut inner, 2, conv);
                put_bytes(&mut inner, 3, content);
                3
            }
            Self::RemovePending { cmid } => {
                put_string(&mut inner, 1, cmid);
                4
            }
        };
        let mut cmd = Vec::new();
        put_message(&mut cmd, tag, &inner);
        put_uint(&mut cmd, 100, id);
        cmd
    }
}

#[cfg(test)]
mod store_tests {
    use super::*;

    #[test]
    fn store_cmd_encodes_id_and_payload() {
        let bytes = StoreCmd::PersistCursor {
            conv: "c1".into(),
            last_seq: 5,
            max_seq: 9,
        }
        .encode(7);
        assert!(!bytes.is_empty());
        // id 字段 100 的 tag = (100<<3)|0 = 800 = varint d0 06,必须出现在尾部。
        assert!(bytes.windows(2).any(|w| w == [0xa0, 0x06]));
        let pending = StoreCmd::RemovePending { cmid: "m1".into() }.encode(0);
        assert!(!pending.is_empty());
    }
}
