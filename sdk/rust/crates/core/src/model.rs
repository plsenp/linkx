//! 领域类型:core 只认识"一条记录"与"一次发送",不认识 protobuf 的字节布局。
//!
//! 分层原因:protobuf 解码属于适配层(native 壳用 proost/生成代码,wasm 壳用
//! JS 的 protobuf 库),core 只做状态推演 —— 这样 core 可以编到任何目标、
//! 契约测试不需要任何编解码依赖。

/// 记录类型。与 `linkx.gateway.v1.Push.kind` 的取值一一对应,但用枚举表达,
/// 避免状态机里散落字符串比较。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    /// 用户消息,占 seq。
    Message,
    /// 会话事件(建群/加人/退群/解散),占 seq。
    ConvEvent,
    /// 撤回记录:**自己**占一个 seq,`revoke_target` 指向被撤回的消息。
    Revoke,
    /// 卡片状态更新,占 seq;客户端按目标 seq + revision 合并。
    CardUpdate,
    /// 已读回执,**不占 seq**(seq 恒 0),不推进游标、不交付正文。
    ReadReceipt,
    /// 服务端新增、本版本还不认识的类型:保留 seq 纪律,按"不渲染"处理。
    Unknown(String),
}

impl Kind {
    pub fn from_wire(kind: &str) -> Self {
        match kind {
            "" => Self::Message,
            "conv_event" => Self::ConvEvent,
            "revoke" => Self::Revoke,
            "card_update" => Self::CardUpdate,
            "read" => Self::ReadReceipt,
            other => Self::Unknown(other.to_owned()),
        }
    }

    /// 转回 `linkx.gateway.v1.Push.kind` / 控制协议 `Record.kind` 的线上取值。
    pub fn as_wire(&self) -> &str {
        match self {
            Self::Message => "",
            Self::ConvEvent => "conv_event",
            Self::Revoke => "revoke",
            Self::CardUpdate => "card_update",
            Self::ReadReceipt => "read",
            Self::Unknown(raw) => raw,
        }
    }

    /// 是否占用会话 seq。已读回执不占,其余(包括未知类型)都占 ——
    /// 未知类型如果被当成不占 seq,会让游标算错,进而丢消息。
    pub fn has_seq(&self) -> bool {
        !matches!(self, Self::ReadReceipt)
    }
}

/// 一条会话记录。payload 是原始 protobuf 字节,core 不解析。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub conv: String,
    pub seq: i64,
    pub ts: i64,
    pub sender: i64,
    pub kind: Kind,
    pub cmid: String,
    pub payload: Vec<u8>,
}

/// 推送进 core 的事件(适配层已解码 protobuf)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Push {
    pub record: Record,
    /// kind=Revoke 时,被撤回消息的 seq(适配层从 Revoke.protobuf 解出)。
    /// 其它 kind 为 None。
    pub revoke_target: Option<i64>,
}

/// 一次待确认的外发消息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSend {
    pub cmid: String,
    pub conv: String,
    pub payload: Vec<u8>,
}

/// 同步层产出的效果(交给适配层执行:交付 UI、拉历史、落盘、重发)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Effect {
    /// 按序交付给业务层(at-least-once;同一 conv 内 seq 严格递增)。
    Deliver(Record),
    /// 发现缺口,请求服务端从 `from_seq`(不含)向前补拉;同一 conv 同时只应有一个在途请求。
    FetchHistory {
        conv: String,
        from_seq: i64,
        limit: u32,
    },
    /// 补拉没有进展也没有更多数据:适配层按退避再试,不要无限循环。
    HistoryIdle { conv: String },
    /// 已读回执(push kind="read")。不占 seq,不进消息流,只通知宿主。
    /// payload 是 `linkx.read.v1.ReadReceipt` 的字节;Sync 不解析业务内容。
    ReadReceipt { conv: String, payload: Vec<u8> },
    /// 游标推进,适配层应落盘(sync.db)。
    Cursor {
        conv: String,
        last_seq: i64,
        max_seq: i64,
    },
    /// 撤回记录已应用:业务层应把 conv 内 target_seq 标记为已撤回。
    RecordRevoked {
        conv: String,
        target_seq: i64,
        revoke_seq: i64,
    },
    /// 通知适配层真正把这条发送发出去(重发时仍是同一 cmid)。
    SendStart { cmid: String, conv: String },
    /// 发送确认(cmid 维度,与 push 的 seq 无关)。
    ///
    /// conv 一并带出来:适配层要用 (conv,seq) 把"自己发的这条"与稍后
    /// 到达的 Push 关联起来,补上 push 里没有的 cmid。
    SendAcked {
        cmid: String,
        conv: String,
        seq: i64,
        dup: bool,
    },
    /// 发送失败:retryable=true 时适配层用**同一个 cmid** 退避重发;false 时交给 UI。
    SendFailed { cmid: String, retryable: bool },
    /// 游标/状态被重置(服务端要求重同步或本地状态损坏)。
    Reset,
}
