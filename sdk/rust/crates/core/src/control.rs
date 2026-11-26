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
    Connect {
        device: String,
        proto_version: u32,
    },
    ProvideToken {
        token: String,
    },
    Send {
        conv: String,
        cmid: String,
        content: Vec<u8>,
    },
    Revoke {
        conv: String,
        cmid: String,
        target_seq: i64,
    },
    Subscribe {
        conv: String,
    },
    Unsubscribe {
        conv: String,
    },
    NetworkChanged,
    Foreground,
    Background,
    SocketData {
        bytes: Vec<u8>,
    },
    SocketClosed {
        reason: String,
    },
    TimerFired {
        id: u32,
        generation: u64,
    },
    Connected,
    Close,

    // ---- 宿主主动发起的查询/操作(2026-11-26 追加) ----
    /// 主动拉一段历史。与内核内部的缺口补拉是两条路:
    /// 这条只把结果交给宿主,不推进 Sync 的游标。
    History {
        conv: String,
        direction: i32,
        seq: i64,
        limit: i32,
        req_id: u32,
    },
    /// 上报已读位置。结果会更新本地已读水位(多端可能更靠前)。
    MarkRead {
        conv: String,
        seq: i64,
    },
    /// 查某个会话里若干 uid 的已读位置。uids 为空表示查自己。
    ReadQuery {
        conv: String,
        uids: Vec<i64>,
    },
    /// 拉群会话列表(含群资料/未读)。
    Dialogs,
    /// 群管理操作。op 是 gateway 原样的 ConvOpRequest 字节 ——
    /// 协议形状由 gateway 定义,内核不做二次建模。
    ConvOp {
        op: Vec<u8>,
    },
    /// 冷数据导出(历史翻到热表尽头之后)。
    Export {
        conv: String,
        direction: i32,
        seq: i64,
        limit: i32,
        req_id: u32,
    },
    /// 启动时回灌同步状态。必须在 Connect 之前发一次,否则内核从 seq 0
    /// 全量补拉历史。
    SyncStateLoaded {
        cursors: Vec<ConvCursor>,
        tombstones: Vec<Tombstone>,
        pending: Vec<PendingSendState>,
    },
    /// 拉群成员列表。
    Members {
        conv: String,
        include_left: bool,
        req_id: u32,
    },
    /// 批量取用户资料。
    Profiles {
        uids: Vec<i64>,
        req_id: u32,
    },
    /// 本地消息查询。这条请求**不经过内核**:native 壳的本地库直接回答,
    /// core 收到它只会返回一个"由宿主库处理"的错误(不可能发生,防御用)。
    QueryMessages(QueryMessagesReq),
    /// 本地库统计。
    LocalStats {
        req_id: u32,
    },
    /// 清理本地库。
    ClearLocal(ClearLocalReq),
    /// 轮询/重签冷数据导出任务。与 Export(建任务)分开:轮询是高频短请求。
    ExportGet {
        task_id: String,
        /// true 时若任务已就绪且下载令牌过期,服务端重签一个。
        refresh: bool,
        req_id: u32,
    },
}

/// 本地消息查询参数(v1)。
///
/// 两种分页方式二选一:conv 内用 before_seq;跨会话用 before_ts。
/// 过滤器可以叠加,语义是 AND。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueryMessagesReq {
    /// 空 = 跨会话。
    pub conv: String,
    /// conv 内分页:取 seq < before_seq;0 = 从最新开始。
    pub before_seq: i64,
    /// 跨会话分页:取 ts < before_ts(毫秒);0 = 从最新开始。
    pub before_ts: i64,
    /// 时间窗 [ts_from, ts_to);0 表示不限。
    pub ts_from: i64,
    pub ts_to: i64,
    /// 0 = 不限发送者。
    pub sender: i64,
    /// 空 = 不限 kind。
    pub kind: String,
    /// 子串搜索(只匹配消息 body 的文本部分);空 = 不搜索。
    pub query: String,
    /// 本次最多返回多少条;0 取默认 50,上限 200。
    pub limit: i32,
    pub req_id: u32,
}

/// 本地库清理范围。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClearLocalReq {
    /// 1=全部消息 2=指定会话 3=指定时间之前(毫秒)。
    pub scope: i32,
    /// scope=2 时必填。
    pub conv: String,
    /// scope=3 时必填。
    pub before_ts: i64,
    pub req_id: u32,
}

/// 本地库返回的一条记录。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct StoredMessage {
    pub conv: String,
    pub seq: i64,
    pub ts: i64,
    pub sender: i64,
    pub kind: String,
    pub cmid: String,
    pub payload: Vec<u8>,
}

/// 同步状态回灌的一条会话游标。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvCursor {
    pub conv: String,
    pub last_seq: i64,
    pub max_seq: i64,
}

/// 同步状态回灌的一条墓碑。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Tombstone {
    pub conv: String,
    pub target_seq: i64,
    pub revoke_seq: i64,
}

/// 同步状态回灌的一条待发送消息。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PendingSendState {
    pub cmid: String,
    pub conv: String,
    pub content: Vec<u8>,
}

impl Request {
    pub fn encode(&self) -> Vec<u8> {
        let mut inner = Vec::new();
        let tag = match self {
            Self::Connect {
                device,
                proto_version,
            } => {
                put_string(&mut inner, 1, device);
                put_uint(&mut inner, 2, *proto_version as u64);
                1
            }
            Self::ProvideToken { token } => {
                put_string(&mut inner, 1, token);
                2
            }
            Self::Send {
                conv,
                cmid,
                content,
            } => {
                put_string(&mut inner, 1, conv);
                put_string(&mut inner, 2, cmid);
                put_bytes(&mut inner, 3, content);
                3
            }
            Self::Revoke {
                conv,
                cmid,
                target_seq,
            } => {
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
            Self::History {
                conv,
                direction,
                seq,
                limit,
                req_id,
            } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *direction as u64);
                put_uint(&mut inner, 3, *seq as u64);
                put_uint(&mut inner, 4, *limit as u64);
                put_uint(&mut inner, 5, *req_id as u64);
                17
            }
            Self::MarkRead { conv, seq } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *seq as u64);
                18
            }
            Self::ReadQuery { conv, uids } => {
                put_string(&mut inner, 1, conv);
                put_packed_uints(&mut inner, 2, uids.iter().map(|v| *v as u64));
                19
            }
            Self::Dialogs => 20,
            Self::ConvOp { op } => {
                put_bytes(&mut inner, 1, op);
                21
            }
            Self::Export {
                conv,
                direction,
                seq,
                limit,
                req_id,
            } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *direction as u64);
                put_uint(&mut inner, 3, *seq as u64);
                put_uint(&mut inner, 4, *limit as u64);
                put_uint(&mut inner, 5, *req_id as u64);
                22
            }
            Self::SyncStateLoaded {
                cursors,
                tombstones,
                pending,
            } => {
                for c in cursors {
                    let mut b = Vec::new();
                    put_string(&mut b, 1, &c.conv);
                    put_uint(&mut b, 2, c.last_seq as u64);
                    put_uint(&mut b, 3, c.max_seq as u64);
                    put_bytes(&mut inner, 1, &b);
                }
                for t in tombstones {
                    let mut b = Vec::new();
                    put_string(&mut b, 1, &t.conv);
                    put_uint(&mut b, 2, t.target_seq as u64);
                    put_uint(&mut b, 3, t.revoke_seq as u64);
                    put_bytes(&mut inner, 2, &b);
                }
                for p in pending {
                    let mut b = Vec::new();
                    put_string(&mut b, 1, &p.cmid);
                    put_string(&mut b, 2, &p.conv);
                    put_bytes(&mut b, 3, &p.content);
                    put_bytes(&mut inner, 3, &b);
                }
                23
            }
            Self::Members {
                conv,
                include_left,
                req_id,
            } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *include_left as u64);
                put_uint(&mut inner, 3, *req_id as u64);
                24
            }
            Self::Profiles { uids, req_id } => {
                put_packed_uints(&mut inner, 1, uids.iter().map(|v| *v as u64));
                put_uint(&mut inner, 2, *req_id as u64);
                25
            }
            Self::QueryMessages(q) => {
                put_string(&mut inner, 1, &q.conv);
                put_uint(&mut inner, 2, q.before_seq as u64);
                put_uint(&mut inner, 3, q.before_ts as u64);
                put_uint(&mut inner, 4, q.ts_from as u64);
                put_uint(&mut inner, 5, q.ts_to as u64);
                put_uint(&mut inner, 6, q.sender as u64);
                put_string(&mut inner, 7, &q.kind);
                put_string(&mut inner, 8, &q.query);
                put_uint(&mut inner, 9, q.limit as u64);
                put_uint(&mut inner, 10, q.req_id as u64);
                26
            }
            Self::LocalStats { req_id } => {
                put_uint(&mut inner, 1, *req_id as u64);
                27
            }
            Self::ClearLocal(c) => {
                put_uint(&mut inner, 1, c.scope as u64);
                put_string(&mut inner, 2, &c.conv);
                put_uint(&mut inner, 3, c.before_ts as u64);
                put_uint(&mut inner, 4, c.req_id as u64);
                28
            }
            Self::ExportGet {
                task_id,
                refresh,
                req_id,
            } => {
                put_string(&mut inner, 1, task_id);
                put_uint(&mut inner, 2, *refresh as u64);
                put_uint(&mut inner, 3, *req_id as u64);
                29
            }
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
                Ok(Self::Connect {
                    device,
                    proto_version,
                })
            }
            2 => Ok(Self::ProvideToken {
                token: first_string(inner)?,
            }),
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
                Ok(Self::Send {
                    conv,
                    cmid,
                    content,
                })
            }
            4 => {
                let (mut conv, mut cmid, mut target_seq) = (String::new(), String::new(), 0i64);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => conv = r.string()?,
                        (2, 2) => cmid = r.string()?,
                        (3, 0) => target_seq = r.varint()? as i64,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::Revoke {
                    conv,
                    cmid,
                    target_seq,
                })
            }
            5 => Ok(Self::Subscribe {
                conv: first_string(inner)?,
            }),
            6 => Ok(Self::Unsubscribe {
                conv: first_string(inner)?,
            }),
            8 => Ok(Self::NetworkChanged),
            9 => Ok(Self::Foreground),
            10 => Ok(Self::Background),
            11 => {
                let mut bytes = Vec::new();
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => bytes = r.bytes()?.to_vec(),
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::SocketData { bytes })
            }
            12 => Ok(Self::SocketClosed {
                reason: first_string(inner)?,
            }),
            13 => {
                let (mut id, mut generation) = (0u32, 0u64);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 0) => id = r.varint()? as u32,
                        (2, 0) => generation = r.varint()?,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::TimerFired { id, generation })
            }
            16 => Ok(Self::Connected),
            15 => Ok(Self::Close),
            17 => {
                let (mut conv, mut direction, mut seq, mut limit, mut req_id) =
                    (String::new(), 0i32, 0i64, 0i32, 0u32);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => conv = r.string()?,
                        (2, 0) => direction = r.varint()? as i32,
                        (3, 0) => seq = r.varint()? as i64,
                        (4, 0) => limit = r.varint()? as i32,
                        (5, 0) => req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::History {
                    conv,
                    direction,
                    seq,
                    limit,
                    req_id,
                })
            }
            18 => {
                let (mut conv, mut seq) = (String::new(), 0i64);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => conv = r.string()?,
                        (2, 0) => seq = r.varint()? as i64,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::MarkRead { conv, seq })
            }
            19 => {
                let mut conv = String::new();
                let mut uids = Vec::new();
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => conv = r.string()?,
                        // repeated 标量在 proto3 里默认 packed;也接受非 packed 写法。
                        (2, 2) => read_packed_uints(&mut r, &mut uids)?,
                        (2, 0) => uids.push(r.varint()? as i64),
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::ReadQuery { conv, uids })
            }
            20 => Ok(Self::Dialogs),
            21 => {
                let mut op = Vec::new();
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => op = r.bytes()?.to_vec(),
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::ConvOp { op })
            }
            22 => {
                let (mut conv, mut direction, mut seq, mut limit, mut req_id) =
                    (String::new(), 0i32, 0i64, 0i32, 0u32);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => conv = r.string()?,
                        (2, 0) => direction = r.varint()? as i32,
                        (3, 0) => seq = r.varint()? as i64,
                        (4, 0) => limit = r.varint()? as i32,
                        (5, 0) => req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::Export {
                    conv,
                    direction,
                    seq,
                    limit,
                    req_id,
                })
            }
            23 => {
                let (mut cursors, mut tombstones, mut pending) =
                    (Vec::new(), Vec::new(), Vec::new());
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => cursors.push(decode_cursor(r.bytes()?)?),
                        (2, 2) => tombstones.push(decode_tombstone(r.bytes()?)?),
                        (3, 2) => pending.push(decode_pending(r.bytes()?)?),
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::SyncStateLoaded {
                    cursors,
                    tombstones,
                    pending,
                })
            }
            24 => {
                let (mut conv, mut include_left, mut req_id) = (String::new(), false, 0u32);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => conv = r.string()?,
                        (2, 0) => include_left = r.varint()? != 0,
                        (3, 0) => req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::Members {
                    conv,
                    include_left,
                    req_id,
                })
            }
            25 => {
                let (mut uids, mut req_id) = (Vec::new(), 0u32);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => read_packed_uints(&mut r, &mut uids)?,
                        (1, 0) => uids.push(r.varint()? as i64),
                        (2, 0) => req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::Profiles { uids, req_id })
            }
            26 => {
                let mut q = QueryMessagesReq::default();
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => q.conv = r.string()?,
                        (2, 0) => q.before_seq = r.varint()? as i64,
                        (3, 0) => q.before_ts = r.varint()? as i64,
                        (4, 0) => q.ts_from = r.varint()? as i64,
                        (5, 0) => q.ts_to = r.varint()? as i64,
                        (6, 0) => q.sender = r.varint()? as i64,
                        (7, 2) => q.kind = r.string()?,
                        (8, 2) => q.query = r.string()?,
                        (9, 0) => q.limit = r.varint()? as i32,
                        (10, 0) => q.req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::QueryMessages(q))
            }
            27 => {
                let mut req_id = 0u32;
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 0) => req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::LocalStats { req_id })
            }
            28 => {
                let mut c = ClearLocalReq::default();
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 0) => c.scope = r.varint()? as i32,
                        (2, 2) => c.conv = r.string()?,
                        (3, 0) => c.before_ts = r.varint()? as i64,
                        (4, 0) => c.req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::ClearLocal(c))
            }
            29 => {
                let (mut task_id, mut refresh, mut req_id) = (String::new(), false, 0u32);
                while let Some((f, w)) = r.next()? {
                    match (f, w) {
                        (1, 2) => task_id = r.string()?,
                        (2, 0) => refresh = r.varint()? != 0,
                        (3, 0) => req_id = r.varint()? as u32,
                        _ => r.skip(w)?,
                    }
                }
                Ok(Self::ExportGet {
                    task_id,
                    refresh,
                    req_id,
                })
            }
            other => Err(ProtoError::BadWireType(other as u8)),
        }
    }
}

fn put_packed_uints<I: Iterator<Item = u64>>(out: &mut Vec<u8>, field: u32, vals: I) {
    let mut packed = Vec::new();
    for v in vals {
        put_varint(&mut packed, v);
    }
    if !packed.is_empty() {
        put_message(out, field, &packed);
    }
}

fn read_packed_uints(r: &mut R, out: &mut Vec<i64>) -> Result<(), ProtoError> {
    let packed = r.bytes()?;
    let mut pr = R::new(packed);
    while pr.p < pr.b.len() {
        out.push(pr.varint()? as i64);
    }
    Ok(())
}

fn decode_cursor(b: &[u8]) -> Result<ConvCursor, ProtoError> {
    let (mut c, mut last_seq, mut max_seq) = (String::new(), 0i64, 0i64);
    let mut r = R::new(b);
    while let Some((f, w)) = r.next()? {
        match (f, w) {
            (1, 2) => c = r.string()?,
            (2, 0) => last_seq = r.varint()? as i64,
            (3, 0) => max_seq = r.varint()? as i64,
            _ => r.skip(w)?,
        }
    }
    Ok(ConvCursor {
        conv: c,
        last_seq,
        max_seq,
    })
}

fn decode_tombstone(b: &[u8]) -> Result<Tombstone, ProtoError> {
    let (mut c, mut target_seq, mut revoke_seq) = (String::new(), 0i64, 0i64);
    let mut r = R::new(b);
    while let Some((f, w)) = r.next()? {
        match (f, w) {
            (1, 2) => c = r.string()?,
            (2, 0) => target_seq = r.varint()? as i64,
            (3, 0) => revoke_seq = r.varint()? as i64,
            _ => r.skip(w)?,
        }
    }
    Ok(Tombstone {
        conv: c,
        target_seq,
        revoke_seq,
    })
}

fn decode_pending(b: &[u8]) -> Result<PendingSendState, ProtoError> {
    let (mut cmid, mut conv, mut content) = (String::new(), String::new(), Vec::new());
    let mut r = R::new(b);
    while let Some((f, w)) = r.next()? {
        match (f, w) {
            (1, 2) => cmid = r.string()?,
            (2, 2) => conv = r.string()?,
            (3, 2) => content = r.bytes()?.to_vec(),
            _ => r.skip(w)?,
        }
    }
    Ok(PendingSendState {
        cmid,
        conv,
        content,
    })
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
    Frame {
        bytes: Vec<u8>,
    },
    OpenSocket,
    CloseSocket {
        reason: u32,
    },
    ScheduleTimer {
        id: u32,
        generation: u64,
        after_ms: u64,
    },
    CancelTimer {
        id: u32,
        generation: u64,
    },
    NeedToken,
    Event(Event),
    StoreCmd {
        id: u64,
        cmd: StoreCmd,
    },
}

/// 业务事件(子集)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    StateChanged {
        state: u32,
    },
    /// 一条按序交付的消息。字段与 `linkx.sdk.v1.Record` 一致:
    /// payload 是业务 protobuf(普通消息为 `linkx.msg.v1.Content`)。
    Deliver {
        conv: String,
        seq: i64,
        ts: i64,
        sender: i64,
        kind: String,
        cmid: String,
        payload: Vec<u8>,
    },
    Cursor {
        conv: String,
        last_seq: i64,
        max_seq: i64,
    },
    SendAcked {
        cmid: String,
        seq: i64,
        dup: bool,
    },
    Revoked {
        conv: String,
        target_seq: i64,
        revoke_seq: i64,
    },
    SendFailed {
        cmid: String,
        retryable: bool,
    },
    Error {
        code: i32,
        msg: String,
    },
    Kicked {
        reason: String,
    },
    Fatal {
        reason: String,
    },
    HistoryRequested {
        conv: String,
        from_seq: i64,
    },

    // ---- 宿主主动查询/操作的结果(2026-11-26 追加) ----
    /// 主动拉取的历史页。与内核补拉的结果分开:这里只给宿主看,不动游标。
    HistoryPage {
        req_id: u32,
        conv: String,
        records: Vec<HistoryRecord>,
        has_more: bool,
        older: i32,
    },
    /// 已读上报的结果。last_seq 是**落库后**的位置,可能比请求大。
    ReadAcked {
        conv: String,
        last_seq: i64,
    },
    ReadQueryResult {
        reads: Vec<ReadStateEntry>,
    },
    DialogsPage {
        dialogs: Vec<DialogEntry>,
    },
    /// 群管理操作的受理确认。业务失败走 Error 事件(与网关一致)。
    ConvOpDone {
        req_id: u32,
        ok: bool,
        code: i32,
        msg: String,
    },
    ExportResult {
        req_id: u32,
        ok: bool,
        payload: Vec<u8>,
    },
    /// 单聊对方的已读回执(不占 seq,由服务端推送)。
    ReadReceipt {
        conv: String,
        reader_uid: i64,
        last_seq: i64,
        ts: i64,
    },
    MembersPage {
        req_id: u32,
        members: Vec<ConvMemberEntry>,
        info: Option<ConvInfoEntry>,
    },
    ProfilesPage {
        req_id: u32,
        profiles: Vec<ProfileEntry>,
    },

    // ---- 本地库(native 壳回答,2026-11-26 追加) ----
    /// 本地消息查询结果。分页游标回给宿主,下一次请求带回来。
    MessageQueryPage {
        req_id: u32,
        records: Vec<StoredMessage>,
        has_more: bool,
        /// 下一次 conv 内分页的锚点(本页最早一条的 seq);0=没有更多。
        next_before_seq: i64,
        /// 下一次跨会话分页的锚点(本页最早一条的 ts)。
        next_before_ts: i64,
    },
    LocalStatsResult {
        req_id: u32,
        msg_count: i64,
        conv_count: i64,
        pending_count: i64,
        db_bytes: i64,
    },
    ClearedResult {
        req_id: u32,
        deleted: i64,
    },
}

/// 历史页里的一条记录(与 `linkx.history.v1.Message` 对齐的展示字段)。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HistoryRecord {
    pub seq: i64,
    pub ts: i64,
    pub sender: i64,
    pub kind: String,
    pub cmid: String,
    pub payload: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ReadStateEntry {
    pub uid: i64,
    pub last_seq: i64,
}

/// 会话列表的一行(群)。单聊不落库,不会出现在这里。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DialogEntry {
    pub conv: String,
    pub last_seq: i64,
    pub last_read_seq: i64,
    pub unread: i32,
    pub name: String,
    pub avatar: String,
    pub member_count: i32,
    pub owner_uid: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvMemberEntry {
    pub uid: i64,
    pub role: i32,
    pub state: i32,
    pub muted_until: i64,
    pub joined_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ConvInfoEntry {
    pub conv: String,
    pub name: String,
    pub avatar: String,
    pub announcement: String,
    pub owner_uid: i64,
    pub member_count: i32,
    pub created_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ProfileEntry {
    pub uid: i64,
    pub name: String,
    pub avatar: String,
    pub updated_ms: i64,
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
            Self::ScheduleTimer {
                id,
                generation,
                after_ms,
            } => {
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
                    Event::Deliver {
                        conv,
                        seq,
                        ts,
                        sender,
                        kind,
                        cmid,
                        payload,
                    } => {
                        // Event.delivered 的 payload 本身就是 Record 消息;
                        // 外层 put_bytes(field=3) 已经负责 oneof 包装,这里
                        // 不能再包一层,否则 Record 会变成 Record{Record{...}}。
                        put_string(&mut ev, 1, conv);
                        put_uint(&mut ev, 2, *seq as u64);
                        put_uint(&mut ev, 3, *ts as u64);
                        put_uint(&mut ev, 4, *sender as u64);
                        put_string(&mut ev, 5, kind);
                        put_string(&mut ev, 6, cmid);
                        put_bytes(&mut ev, 7, payload);
                        3
                    }
                    Event::Cursor {
                        conv,
                        last_seq,
                        max_seq,
                    } => {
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
                    Event::Revoked {
                        conv,
                        target_seq,
                        revoke_seq,
                    } => {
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
                    Event::HistoryPage {
                        req_id,
                        conv,
                        records,
                        has_more,
                        older,
                    } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        put_string(&mut ev, 2, conv);
                        for rec in records {
                            let mut b = Vec::new();
                            put_uint(&mut b, 1, rec.seq as u64);
                            put_uint(&mut b, 2, rec.ts as u64);
                            put_uint(&mut b, 3, rec.sender as u64);
                            put_string(&mut b, 4, &rec.kind);
                            put_string(&mut b, 5, &rec.cmid);
                            put_bytes(&mut b, 6, &rec.payload);
                            put_message(&mut ev, 3, &b);
                        }
                        put_uint(&mut ev, 4, *has_more as u64);
                        put_uint(&mut ev, 5, *older as u64);
                        12
                    }
                    Event::ReadAcked { conv, last_seq } => {
                        put_string(&mut ev, 1, conv);
                        put_uint(&mut ev, 2, *last_seq as u64);
                        13
                    }
                    Event::ReadQueryResult { reads } => {
                        for r in reads {
                            let mut b = Vec::new();
                            put_uint(&mut b, 1, r.uid as u64);
                            put_uint(&mut b, 2, r.last_seq as u64);
                            put_message(&mut ev, 1, &b);
                        }
                        14
                    }
                    Event::DialogsPage { dialogs } => {
                        for d in dialogs {
                            let mut b = Vec::new();
                            put_string(&mut b, 1, &d.conv);
                            put_uint(&mut b, 2, d.last_seq as u64);
                            put_uint(&mut b, 3, d.last_read_seq as u64);
                            put_uint(&mut b, 4, d.unread as u64);
                            put_string(&mut b, 5, &d.name);
                            put_string(&mut b, 6, &d.avatar);
                            put_uint(&mut b, 7, d.member_count as u64);
                            put_uint(&mut b, 8, d.owner_uid as u64);
                            put_message(&mut ev, 1, &b);
                        }
                        15
                    }
                    Event::ConvOpDone {
                        req_id,
                        ok,
                        code,
                        msg,
                    } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        put_uint(&mut ev, 2, *ok as u64);
                        put_uint(&mut ev, 3, *code as u64);
                        put_string(&mut ev, 4, msg);
                        16
                    }
                    Event::ExportResult {
                        req_id,
                        ok,
                        payload,
                    } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        put_uint(&mut ev, 2, *ok as u64);
                        put_bytes(&mut ev, 3, payload);
                        17
                    }
                    Event::ReadReceipt {
                        conv,
                        reader_uid,
                        last_seq,
                        ts,
                    } => {
                        put_string(&mut ev, 1, conv);
                        put_uint(&mut ev, 2, *reader_uid as u64);
                        put_uint(&mut ev, 3, *last_seq as u64);
                        put_uint(&mut ev, 4, *ts as u64);
                        18
                    }
                    Event::MembersPage {
                        req_id,
                        members,
                        info,
                    } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        for m in members {
                            let mut b = Vec::new();
                            put_uint(&mut b, 1, m.uid as u64);
                            put_uint(&mut b, 2, m.role as u64);
                            put_uint(&mut b, 3, m.state as u64);
                            put_uint(&mut b, 4, m.muted_until as u64);
                            put_uint(&mut b, 5, m.joined_ms as u64);
                            put_message(&mut ev, 2, &b);
                        }
                        if let Some(i) = info {
                            let mut b = Vec::new();
                            put_string(&mut b, 1, &i.conv);
                            put_string(&mut b, 2, &i.name);
                            put_string(&mut b, 3, &i.avatar);
                            put_string(&mut b, 4, &i.announcement);
                            put_uint(&mut b, 5, i.owner_uid as u64);
                            put_uint(&mut b, 6, i.member_count as u64);
                            put_uint(&mut b, 7, i.created_ms as u64);
                            put_message(&mut ev, 3, &b);
                        }
                        19
                    }
                    Event::ProfilesPage { req_id, profiles } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        for p in profiles {
                            let mut b = Vec::new();
                            put_uint(&mut b, 1, p.uid as u64);
                            put_string(&mut b, 2, &p.name);
                            put_string(&mut b, 3, &p.avatar);
                            put_uint(&mut b, 4, p.updated_ms as u64);
                            put_message(&mut ev, 2, &b);
                        }
                        20
                    }
                    Event::MessageQueryPage {
                        req_id,
                        records,
                        has_more,
                        next_before_seq,
                        next_before_ts,
                    } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        for r in records {
                            let mut b = Vec::new();
                            put_string(&mut b, 1, &r.conv);
                            put_uint(&mut b, 2, r.seq as u64);
                            put_uint(&mut b, 3, r.ts as u64);
                            put_uint(&mut b, 4, r.sender as u64);
                            put_string(&mut b, 5, &r.kind);
                            put_string(&mut b, 6, &r.cmid);
                            put_bytes(&mut b, 7, &r.payload);
                            put_message(&mut ev, 2, &b);
                        }
                        put_uint(&mut ev, 3, *has_more as u64);
                        put_uint(&mut ev, 4, *next_before_seq as u64);
                        put_uint(&mut ev, 5, *next_before_ts as u64);
                        21
                    }
                    Event::LocalStatsResult {
                        req_id,
                        msg_count,
                        conv_count,
                        pending_count,
                        db_bytes,
                    } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        put_uint(&mut ev, 2, *msg_count as u64);
                        put_uint(&mut ev, 3, *conv_count as u64);
                        put_uint(&mut ev, 4, *pending_count as u64);
                        put_uint(&mut ev, 5, *db_bytes as u64);
                        22
                    }
                    Event::ClearedResult { req_id, deleted } => {
                        put_uint(&mut ev, 1, *req_id as u64);
                        put_uint(&mut ev, 2, *deleted as u64);
                        23
                    }
                };
                // 注意:要把 Event 消息写进 Reply 的 inner,而不是另建一个
                // 局部 payload 后丢掉 —— 后者会让所有 Reply::Event 变成 0 长度。
                put_bytes(&mut inner, etag, &ev);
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
        assert_eq!(
            Request::decode(&Request::Foreground.encode()).unwrap(),
            Request::Foreground
        );
    }

    #[test]
    fn request_roundtrip_extended_fields() {
        let cases = [
            Request::Revoke {
                conv: "p:1:2".into(),
                cmid: "m1".into(),
                target_seq: 42,
            },
            Request::SocketData {
                bytes: vec![0, 1, 2, 255],
            },
            Request::TimerFired {
                id: 4,
                generation: 99,
            },
        ];
        for req in cases {
            assert_eq!(Request::decode(&req.encode()).unwrap(), req);
        }
    }

    #[test]
    fn request_roundtrip_queries_and_sync_state() {
        let cases = vec![
            Request::History {
                conv: "g:1".into(),
                direction: 1,
                seq: 50,
                limit: 20,
                req_id: 7,
            },
            Request::MarkRead {
                conv: "g:1".into(),
                seq: 10,
            },
            Request::ReadQuery {
                conv: "p:1:2".into(),
                uids: vec![1, 2],
            },
            Request::Dialogs,
            Request::ConvOp {
                op: vec![0x0a, 0x01, b'x'],
            },
            Request::Export {
                conv: "g:1".into(),
                direction: 1,
                seq: 0,
                limit: 500,
                req_id: 8,
            },
            Request::ExportGet {
                task_id: "task-1".into(),
                refresh: true,
                req_id: 9,
            },
            Request::SyncStateLoaded {
                cursors: vec![ConvCursor {
                    conv: "g:1".into(),
                    last_seq: 5,
                    max_seq: 9,
                }],
                tombstones: vec![Tombstone {
                    conv: "g:1".into(),
                    target_seq: 3,
                    revoke_seq: 4,
                }],
                pending: vec![PendingSendState {
                    cmid: "m1".into(),
                    conv: "g:1".into(),
                    content: vec![1, 2, 3],
                }],
            },
            Request::Members {
                conv: "g:1".into(),
                include_left: true,
                req_id: 9,
            },
            Request::Profiles {
                uids: vec![1, 2, 3],
                req_id: 10,
            },
        ];
        for req in cases {
            assert_eq!(Request::decode(&req.encode()).unwrap(), req);
        }
    }

    #[test]
    fn reply_frame_roundtrip() {
        let reply = Reply::Frame {
            bytes: vec![0xde, 0xad],
        };
        assert_eq!(reply.encode(), vec![0x0a, 0x04, 0x0a, 0x02, 0xde, 0xad]);
    }

    #[test]
    fn reply_event_carries_the_event_payload() {
        // 回归:encode 曾把 Event 写进局部变量后丢掉,导致所有业务事件都是
        // 0 长度的 Reply.event,宿主永远看不到 StateChanged/Deliver。
        let reply = Reply::Event(Event::StateChanged { state: 4 });
        assert_eq!(
            reply.encode(),
            vec![0x3a, 0x04, 0x0a, 0x02, 0x08, 0x04],
            "Reply.event 必须包含 StateChanged{{state=4}}"
        );
        let reply = Reply::Event(Event::Error {
            code: 4,
            msg: "timeout".into(),
        });
        assert!(reply.encode().len() > 2);

        // 回归:Deliver 的事件 payload 是 Record,不能再套一层 Record。
        let reply = Reply::Event(Event::Deliver {
            conv: "p:1:2".into(),
            seq: 1,
            ts: 0,
            sender: 0,
            kind: String::new(),
            cmid: String::new(),
            payload: Vec::new(),
        });
        assert_eq!(
            reply.encode(),
            vec![
                0x3a, 0x0b, // Reply.event, len=11
                0x1a, 0x09, // Event.delivered, len=9
                0x0a, 0x05, b'p', b':', b'1', b':', b'2', // conv
                0x10, 0x01, // seq
            ]
        );

        // 完整 Record:ts/sender/cmid/payload 都必须出现在 delivered 里。
        let reply = Reply::Event(Event::Deliver {
            conv: "p:1:2".into(),
            seq: 1,
            ts: 5,
            sender: 1001,
            kind: "card_update".into(),
            cmid: "m1".into(),
            payload: b"hi".to_vec(),
        });
        assert_eq!(
            reply.encode(),
            vec![
                0x3a, 0x25, // Reply.event, len=37
                0x1a, 0x23, // Event.delivered(Record), len=35
                0x0a, 0x05, b'p', b':', b'1', b':', b'2', // conv
                0x10, 0x01, // seq
                0x18, 0x05, // ts
                0x20, 0xe9, 0x07, // sender=1001
                0x2a, 0x0b, b'c', b'a', b'r', b'd', b'_', b'u', b'p', b'd', b'a', b't',
                b'e', // kind
                0x32, 0x02, b'm', b'1', // cmid
                0x3a, 0x02, b'h', b'i', // payload
            ]
        );
    }
}

/// 存储通道指令(宿主执行后回 `StoreResult`;P2 先覆盖同步状态落盘)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreCmd {
    PersistCursor {
        conv: String,
        last_seq: i64,
        max_seq: i64,
    },
    PersistTombstone {
        conv: String,
        target_seq: i64,
        revoke_seq: i64,
    },
    PersistPending {
        cmid: String,
        conv: String,
        content: Vec<u8>,
    },
    RemovePending {
        cmid: String,
    },
    /// 把一条已交付的消息写进本地库。主键是 (conv, seq),重复交付幂等。
    UpsertMsgs {
        conv: String,
        seq: i64,
        ts: i64,
        sender: i64,
        kind: String,
        cmid: String,
        payload: Vec<u8>,
    },
}

impl StoreCmd {
    pub fn encode(&self, id: u64) -> Vec<u8> {
        let mut inner = Vec::new();
        let tag = match self {
            Self::PersistCursor {
                conv,
                last_seq,
                max_seq,
            } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *last_seq as u64);
                put_uint(&mut inner, 3, *max_seq as u64);
                1
            }
            Self::PersistTombstone {
                conv,
                target_seq,
                revoke_seq,
            } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *target_seq as u64);
                put_uint(&mut inner, 3, *revoke_seq as u64);
                2
            }
            Self::PersistPending {
                cmid,
                conv,
                content,
            } => {
                put_string(&mut inner, 1, cmid);
                put_string(&mut inner, 2, conv);
                put_bytes(&mut inner, 3, content);
                3
            }
            Self::RemovePending { cmid } => {
                put_string(&mut inner, 1, cmid);
                4
            }
            Self::UpsertMsgs {
                conv,
                seq,
                ts,
                sender,
                kind,
                cmid,
                payload,
            } => {
                put_string(&mut inner, 1, conv);
                put_uint(&mut inner, 2, *seq as u64);
                put_uint(&mut inner, 3, *ts as u64);
                put_uint(&mut inner, 4, *sender as u64);
                put_string(&mut inner, 5, kind);
                put_string(&mut inner, 6, cmid);
                put_bytes(&mut inner, 7, payload);
                5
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
