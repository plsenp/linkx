//! LengthField v2 分帧与 protobuf payload 的原始字节容器。
//!
//! 线上格式(与 `gwx/transport/codec` 的网关装配逐字节一致):
//!
//! ```text
//! |4B 总长(大端)|1B version|CmdSize B cmd|SeqSize B seq|1B extLen|ext |payload|
//! \________________ 定长前缀(固定 11B,默认配置)____________/ \_ 变长 _/ \_ 变长 _/
//! ```
//!
//! - 总长 = 定长前缀余部(version+cmd+seq+extLen)+ ext + payload,不含 4B 总长字段;
//! - 网关装配:`version=2, cmd_size=1, seq_size=4, max_payload=64KB`
//!   (见 `internal/gateway/server.go`),本模块的 [`CodecConfig::gateway`] 与之对齐;
//! - `max_payload` **只约束 payload**,扩展区由 extLen 的 1 字节宽度单独约束(≤255B);
//! - Decode 拷贝出独立内存(不引用入参),Encode 返回新分配的字节。
//!
//! 校验顺序与 gwx 一致(顺序本身是契约的一部分,客户端与服务端的拒绝时机要对齐):
//! 版本 → 总长合法性 → 扩展区越界 → payload 配额 → 缓冲是否够一帧。
//! payload 超限会在"还没收满一帧"时就拒,不必等攒满;
//! 其余错误的 `used` 恒为 0,上层一律当协议错误处理。

use std::fmt;

/// 长度字段宽度(4B 大端)。
pub const LENGTH_FIELD_SIZE: usize = 4;
/// 版本字节宽度。
pub const VERSION_SIZE: usize = 1;
/// 扩展区长度字段宽度(1B)。
pub const EXT_LEN_SIZE: usize = 1;
/// 扩展区字节数上限(由 extLen 的宽度决定)。
pub const MAX_EXT_LEN: usize = u8::MAX as usize;
/// 网关当前的线上协议版本。
pub const GATEWAY_VERSION: u8 = 2;
/// 网关单帧 payload 上限:64KB。大内容走存储 + URL,不进消息帧。
pub const GATEWAY_MAX_PAYLOAD: usize = 64 << 10;

/// 编解码器配置。零值字段不会被"自动补默认",请显式用 [`CodecConfig::gateway`]
/// 或 [`Default`];这避免"少配一个字段就悄悄换了线上格式"。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CodecConfig {
    /// 版本字节:Decode 遇到其他版本返回 [`WireError::BadVersion`]。
    pub version: u8,
    /// cmd 线上宽度:1 或 2 字节。
    pub cmd_size: usize,
    /// seq 线上宽度:2 或 4 字节。
    pub seq_size: usize,
    /// 单帧 payload 上限(不含扩展区)。
    pub max_payload: usize,
}

impl CodecConfig {
    /// 与网关 `internal/gateway/server.go` 的装配完全一致的配置。
    pub const fn gateway() -> Self {
        Self {
            version: GATEWAY_VERSION,
            cmd_size: 1,
            seq_size: 4,
            max_payload: GATEWAY_MAX_PAYLOAD,
        }
    }
}

impl Default for CodecConfig {
    fn default() -> Self {
        Self::gateway()
    }
}

/// 一帧:帧头字段 + 原始 payload 字节。
///
/// P0 不解析 payload(protobuf 由上层/绑定层用生成代码解码);这里只保证
/// 分帧与字段宽度,这样 core 可以完全不依赖 prost。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    /// 业务命令号(`linkx.gateway.v1.Cmd` 的枚举值),线上宽度由配置决定。
    pub cmd: u16,
    /// 连接内请求关联号,重连归零;不是消息身份(消息关联键是 cmid)。
    pub seq: u32,
    /// 扩展区原始字节(TLV 数组,当前只有 type=1 分片键在用)。
    pub ext: Vec<u8>,
    /// payload 原始字节(protobuf 序列化结果)。
    pub payload: Vec<u8>,
}

impl Frame {
    /// 构造一个没有扩展区的帧。
    pub fn new(cmd: u16, seq: u32, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            cmd,
            seq,
            ext: Vec::new(),
            payload: payload.into(),
        }
    }
}

/// 配置错误:构造 [`Codec`] 时一次性检查,而不是每帧都检查。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigError {
    /// cmd 宽度必须是 1 或 2。
    BadCmdSize(usize),
    /// seq 宽度必须是 2 或 4。
    BadSeqSize(usize),
    /// payload 上限必须 >0 且不超过 1GB(与 gwx 一致)。
    BadMaxPayload(usize),
    /// 该配置的最大帧长超出平台 usize(32 位目标要拦住)。
    FrameTooLargeForPlatform,
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BadCmdSize(n) => write!(f, "cmd_size must be 1 or 2, got {n}"),
            Self::BadSeqSize(n) => write!(f, "seq_size must be 2 or 4, got {n}"),
            Self::BadMaxPayload(n) => write!(f, "max_payload out of range: {n}"),
            Self::FrameTooLargeForPlatform => write!(f, "max frame length exceeds usize"),
        }
    }
}

impl std::error::Error for ConfigError {}

/// 分帧错误。除 [`WireError::Incomplete`] 外都应视为协议错误并关闭连接。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WireError {
    /// 输入还不足以判断/凑满一帧,继续读。
    Incomplete,
    /// 版本字节与配置不符。
    BadVersion { got: u8, want: u8 },
    /// 总长连定长前缀都装不下,或扩展区越界。
    Malformed,
    /// 声明的 payload 超过配额(早拒,不必等收满)。
    FrameTooLarge { payload: usize, max: usize },
    /// Encode 时字段超出配置宽度。
    FieldOverflow { field: &'static str },
    /// Encode 时扩展区超过 255B(extLen 表达不了)。
    ExtTooLong { len: usize },
}

impl fmt::Display for WireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomplete => write!(f, "incomplete frame"),
            Self::BadVersion { got, want } => {
                write!(f, "bad frame version: got {got}, want {want}")
            }
            Self::Malformed => write!(f, "malformed frame"),
            Self::FrameTooLarge { payload, max } => {
                write!(f, "payload too large: {payload} > {max}")
            }
            Self::FieldOverflow { field } => write!(f, "field overflow: {field}"),
            Self::ExtTooLong { len } => write!(f, "ext too long: {len} > {MAX_EXT_LEN}"),
        }
    }
}

impl std::error::Error for WireError {}

/// 无状态编解码器,可跨连接共享并发调用(只读配置)。
#[derive(Debug, Clone, Copy)]
pub struct Codec {
    cfg: CodecConfig,
    fixed: usize,
    header: usize,
}

impl Codec {
    /// 按配置构造;非法配置在启动期就失败,而不是等到第一帧。
    pub fn new(cfg: CodecConfig) -> Result<Self, ConfigError> {
        if cfg.cmd_size != 1 && cfg.cmd_size != 2 {
            return Err(ConfigError::BadCmdSize(cfg.cmd_size));
        }
        if cfg.seq_size != 2 && cfg.seq_size != 4 {
            return Err(ConfigError::BadSeqSize(cfg.seq_size));
        }
        // 与 gwx 相同:上限 1GB。上限本身也保证总长能放进 u32。
        if cfg.max_payload == 0 || cfg.max_payload > 1 << 30 {
            return Err(ConfigError::BadMaxPayload(cfg.max_payload));
        }
        let fixed = VERSION_SIZE + cfg.cmd_size + cfg.seq_size + EXT_LEN_SIZE;
        let header = LENGTH_FIELD_SIZE + fixed;
        // 32 位目标(wasm32)上 usize 只有 4GB,最大帧长必须能表示。
        let max_frame = header
            .checked_add(MAX_EXT_LEN)
            .and_then(|v| v.checked_add(cfg.max_payload))
            .ok_or(ConfigError::FrameTooLargeForPlatform)?;
        if max_frame > usize::MAX {
            return Err(ConfigError::FrameTooLargeForPlatform);
        }
        Ok(Self {
            cfg,
            fixed,
            header,
        })
    }

    /// 网关配置的快捷构造(默认配置)。
    pub fn gateway() -> Self {
        Self::new(CodecConfig::gateway()).expect("gateway config is valid")
    }

    /// 当前配置。
    pub fn config(&self) -> CodecConfig {
        self.cfg
    }

    /// 定长前缀字节数(默认配置为 11)。
    pub fn header_len(&self) -> usize {
        self.header
    }

    /// 只凭头部计算整帧长度,不要求整帧到位。
    ///
    /// 与 [`Codec::decode`] 复用同一份校验逻辑,因此对同一帧前缀两者不会给出
    /// 不同的长度或错误(这正是"早拒"能成立的前提)。
    pub fn frame_size(&self, head: &[u8]) -> Result<usize, WireError> {
        if head.len() < self.header {
            return Err(WireError::Incomplete);
        }
        if head[LENGTH_FIELD_SIZE] != self.cfg.version {
            return Err(WireError::BadVersion {
                got: head[LENGTH_FIELD_SIZE],
                want: self.cfg.version,
            });
        }
        let n = u32::from_be_bytes([head[0], head[1], head[2], head[3]]) as usize;
        if n < self.fixed {
            return Err(WireError::Malformed);
        }
        let ext_len = head[self.header - 1] as usize;
        if self.fixed + ext_len > n {
            return Err(WireError::Malformed);
        }
        let payload = n - self.fixed - ext_len;
        if payload > self.cfg.max_payload {
            return Err(WireError::FrameTooLarge {
                payload,
                max: self.cfg.max_payload,
            });
        }
        LENGTH_FIELD_SIZE
            .checked_add(n)
            .ok_or(WireError::Malformed)
    }

    /// 解一帧。返回帧与消耗的字节数:
    /// 输入可以包含后续帧(`used` 只覆盖当前帧),上层按 `used` 推进缓冲。
    pub fn decode(&self, buf: &[u8]) -> Result<(Frame, usize), WireError> {
        let frame_len = self.frame_size(buf)?;
        if buf.len() < frame_len {
            return Err(WireError::Incomplete);
        }

        let mut off = LENGTH_FIELD_SIZE + VERSION_SIZE;
        let cmd = if self.cfg.cmd_size == 1 {
            let v = buf[off] as u16;
            off += 1;
            v
        } else {
            let v = u16::from_be_bytes([buf[off], buf[off + 1]]);
            off += 2;
            v
        };
        let seq = if self.cfg.seq_size == 2 {
            let v = u16::from_be_bytes([buf[off], buf[off + 1]]) as u32;
            off += 2;
            v
        } else {
            let v = u32::from_be_bytes([buf[off], buf[off + 1], buf[off + 2], buf[off + 3]]);
            off += 4;
            v
        };
        let ext_len = buf[off] as usize;
        off += 1;
        let ext_end = off + ext_len;
        // frame_size 已经保证 ext_end <= frame_len。
        let ext = buf[off..ext_end].to_vec();
        let payload = buf[ext_end..frame_len].to_vec();
        Ok((
            Frame {
                cmd,
                seq,
                ext,
                payload,
            },
            frame_len,
        ))
    }

    /// 编一帧(返回新分配的字节,线上顺序 ext 在 payload 前)。
    pub fn encode(&self, f: &Frame) -> Result<Vec<u8>, WireError> {
        if f.ext.len() > MAX_EXT_LEN {
            return Err(WireError::ExtTooLong { len: f.ext.len() });
        }
        if f.payload.len() > self.cfg.max_payload {
            return Err(WireError::FrameTooLarge {
                payload: f.payload.len(),
                max: self.cfg.max_payload,
            });
        }
        if self.cfg.cmd_size == 1 && f.cmd > u8::MAX as u16 {
            return Err(WireError::FieldOverflow { field: "cmd" });
        }
        if self.cfg.seq_size == 2 && f.seq > u16::MAX as u32 {
            return Err(WireError::FieldOverflow { field: "seq" });
        }

        let body = self.fixed + f.ext.len() + f.payload.len();
        let total = u32::try_from(body).map_err(|_| WireError::FieldOverflow { field: "frame" })?;
        let mut out = Vec::with_capacity(LENGTH_FIELD_SIZE + body);
        out.extend_from_slice(&total.to_be_bytes());
        out.push(self.cfg.version);
        if self.cfg.cmd_size == 1 {
            out.push(f.cmd as u8);
        } else {
            out.extend_from_slice(&f.cmd.to_be_bytes());
        }
        if self.cfg.seq_size == 2 {
            out.extend_from_slice(&(f.seq as u16).to_be_bytes());
        } else {
            out.extend_from_slice(&f.seq.to_be_bytes());
        }
        out.push(f.ext.len() as u8);
        out.extend_from_slice(&f.ext);
        out.extend_from_slice(&f.payload);
        Ok(out)
    }
}

/// 在扩展区里查找 TLV 的 `typ`,返回 value 视图(引用 `ext`,不拷贝)。
///
/// 与 gwx `codec.Lookup` 语义一致:
/// - 未找到返回 `None`;找到但 value 为空返回 `Some(&[])`;
/// - 扩展区畸形(TLV 的 len 越界)按"没找到"处理,不返回错误 ——
///   分帧只依赖总长与 extLen,畸形 TLV 不应导致关连接。
pub fn lookup_ext(ext: &[u8], typ: u8) -> Option<&[u8]> {
    let mut i = 0;
    while i + 2 <= ext.len() {
        let cur_type = ext[i];
        let len = ext[i + 1] as usize;
        if i + 2 + len > ext.len() {
            return None;
        }
        let value = &ext[i + 2..i + 2 + len];
        if cur_type == typ {
            return Some(value);
        }
        i += 2 + len;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_gateway_config() {
        let c = Codec::gateway();
        assert_eq!(c.config(), CodecConfig::gateway());
        assert_eq!(c.config().version, 2);
        assert_eq!(c.config().cmd_size, 1);
        assert_eq!(c.config().seq_size, 4);
        assert_eq!(c.config().max_payload, 64 << 10);
        assert_eq!(c.header_len(), 11);
    }

    fn frame(cmd: u16, seq: u32, payload: &[u8]) -> Frame {
        Frame::new(cmd, seq, payload.to_vec())
    }

    #[test]
    fn decode_returns_incomplete_for_partial_input() {
        let c = Codec::gateway();
        let f = frame(1, 0, b"hello");
        let enc = c.encode(&f).expect("encode");
        assert_eq!(c.decode(&enc[..3]).unwrap_err(), WireError::Incomplete);
        assert_eq!(c.decode(&enc[..enc.len() - 1]).unwrap_err(), WireError::Incomplete);
        assert_eq!(c.decode(&[]).unwrap_err(), WireError::Incomplete);
    }

    #[test]
    fn decode_rejects_bad_version_before_length() {
        let c = Codec::gateway();
        let mut enc = c.encode(&frame(1, 0, b"x")).expect("encode");
        enc[LENGTH_FIELD_SIZE] = 99;
        assert_eq!(
            c.decode(&enc).unwrap_err(),
            WireError::BadVersion { got: 99, want: 2 }
        );
    }

    #[test]
    fn decode_rejects_length_smaller_than_fixed() {
        let c = Codec::gateway();
        let mut buf = vec![0u8; c.header_len()];
        buf[..LENGTH_FIELD_SIZE].copy_from_slice(&2u32.to_be_bytes()); // < fixed(7)
        buf[LENGTH_FIELD_SIZE] = 2;
        assert_eq!(c.decode(&buf).unwrap_err(), WireError::Malformed);
    }

    #[test]
    fn decode_rejects_oversize_payload_early() {
        // 只给头部、payload 一个字节都没到,但声明的 payload 超限:必须早拒,
        // 不能等攒满 —— 否则恶意长度可以让客户端无限缓冲。
        let c = Codec::gateway();
        let ext_len = 0u32;
        let payload = (c.config().max_payload + 1) as u32;
        let total = c.header_len() as u32 - LENGTH_FIELD_SIZE as u32 + ext_len + payload;
        let mut buf = vec![0u8; c.header_len()];
        buf[..LENGTH_FIELD_SIZE].copy_from_slice(&total.to_be_bytes());
        buf[LENGTH_FIELD_SIZE] = c.config().version;
        assert_eq!(
            c.decode(&buf).unwrap_err(),
            WireError::FrameTooLarge {
                payload: c.config().max_payload + 1,
                max: c.config().max_payload,
            }
        );
    }

    #[test]
    fn decode_stops_at_first_frame_and_reports_used() {
        let c = Codec::gateway();
        let a = c.encode(&frame(1, 10, b"a")).expect("encode a");
        let b = c.encode(&frame(2, 11, b"bb")).expect("encode b");
        let mut buf = a.clone();
        buf.extend_from_slice(&b);
        let (fa, used) = c.decode(&buf).expect("decode a");
        assert_eq!(used, a.len());
        assert_eq!(fa, frame(1, 10, b"a"));
        let (fb, used2) = c.decode(&buf[used..]).expect("decode b");
        assert_eq!(used2, b.len());
        assert_eq!(fb, frame(2, 11, b"bb"));
    }

    #[test]
    fn encode_rejects_field_and_ext_overflow() {
        let c = Codec::gateway();
        assert_eq!(
            c.encode(&frame(256, 0, b"")).unwrap_err(),
            WireError::FieldOverflow { field: "cmd" }
        );
        let big_ext = Frame {
            cmd: 1,
            seq: 0,
            ext: vec![0u8; MAX_EXT_LEN + 1],
            payload: Vec::new(),
        };
        assert_eq!(
            c.encode(&big_ext).unwrap_err(),
            WireError::ExtTooLong {
                len: MAX_EXT_LEN + 1
            }
        );
        let big_payload = frame(1, 0, &vec![0u8; c.config().max_payload + 1]);
        assert_eq!(
            c.encode(&big_payload).unwrap_err(),
            WireError::FrameTooLarge {
                payload: c.config().max_payload + 1,
                max: c.config().max_payload,
            }
        );

        let narrow = Codec::new(CodecConfig {
            version: 2,
            cmd_size: 1,
            seq_size: 2,
            max_payload: 64,
        })
        .expect("config");
        assert_eq!(
            narrow.encode(&frame(1, 65536, b"")).unwrap_err(),
            WireError::FieldOverflow { field: "seq" }
        );
    }

    #[test]
    fn roundtrip_all_boundaries() {
        let c = Codec::gateway();
        for payload_len in [0usize, 1, 2, 7, 255, 256, 1024, 65535, 65536] {
            let payload = vec![0xABu8; payload_len];
            let f = Frame {
                cmd: 255,
                seq: u32::MAX,
                ext: vec![0x01, 0x02, 0xAA, 0xBB],
                payload,
            };
            let enc = c.encode(&f).unwrap_or_else(|e| panic!("len {payload_len}: {e}"));
            let (got, used) = c
                .decode(&enc)
                .unwrap_or_else(|e| panic!("len {payload_len}: {e}"));
            assert_eq!(used, enc.len());
            assert_eq!(got, f);
        }
    }

    #[test]
    fn config_validation() {
        assert!(matches!(
            Codec::new(CodecConfig {
                cmd_size: 3,
                ..CodecConfig::gateway()
            }),
            Err(ConfigError::BadCmdSize(3))
        ));
        assert!(matches!(
            Codec::new(CodecConfig {
                seq_size: 1,
                ..CodecConfig::gateway()
            }),
            Err(ConfigError::BadSeqSize(1))
        ));
        assert!(matches!(
            Codec::new(CodecConfig {
                max_payload: 0,
                ..CodecConfig::gateway()
            }),
            Err(ConfigError::BadMaxPayload(0))
        ));
    }

    #[test]
    fn lookup_ext_semantics() {
        // TLV: type=1 len=4 "c-42" + type=2 len=0(空 value)+ 畸形尾巴
        let ext = [1u8, 4, b'c', b'-', b'4', b'2', 2, 0, 9, 3];
        assert_eq!(lookup_ext(&ext, 1), Some(&b"c-42"[..]));
        assert_eq!(lookup_ext(&ext, 2), Some(&[][..]));
        assert_eq!(lookup_ext(&ext, 3), None);
        // 畸形 TLV(len 越界):按"没找到"处理,不 panic。
        assert_eq!(lookup_ext(&[1u8, 9, b'x'], 1), None);
        assert_eq!(lookup_ext(&[1u8], 1), None);
        assert_eq!(lookup_ext(&[], 1), None);
    }
}
