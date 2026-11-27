//! L3 同步状态机(单会话集合)。
//!
//! 三条不变量(与 docs/sdk.md §4 一致):
//!
//! - **I1 游标只滞后不超前**:`last_seq` 只在"连续交付"时推进;没见过的 seq 绝不越过。
//! - **I2 缺口不交付**:收到 seq > last+1 时先缓存,补拉填上后才连续交付。
//! - **I3 重复丢弃**:seq <= last 直接丢;cmid 重发由发送侧幂等,不在这里造第二条。
//!
//! 这个模块不联网、不落盘、不读时钟:所有输入来自 [`Sync::on_push`] /
//! [`Sync::on_history_page`];所有输出是 [`Effect`],由适配层执行。

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::model::{Effect, Kind, PendingSend, Push, Record};

/// 单次补拉的默认条数(服务端上限 200,这里取保守值)。
pub const HISTORY_PAGE_LIMIT: u32 = 50;

#[derive(Debug, Default)]
struct ConvState {
    /// 已连续交付到的位置(没有缺口)。0 表示还没收到/还没订阅。
    last_seq: i64,
    /// 见过的最大 seq(用于未读与"要不要补拉"判断)。
    max_seq: i64,
    subscribed: bool,
    /// 缺口缓存:seq -> record,只在 subscribed 时保存。
    gap: BTreeMap<i64, Record>,
    /// 已发起的补拉锚点(避免同一缺口重复发请求;None 表示没有在途补拉)。
    fetching_from: Option<i64>,
    /// 停止投递:遇到服务端明确要求重同步时置位。
    cursor_broken: bool,
}

/// L3 同步状态机。一个实例对应一个账号(多账号各建一个)。
#[derive(Debug, Default)]
pub struct Sync {
    convs: HashMap<String, ConvState>,
    /// (conv, target_seq) → revoke_seq。重启后由适配层从 sync.db 回放。
    tombstones: HashSet<(String, i64)>,
    /// cmid -> 待确认发送。ack 之前同 cmid 重发是安全的。
    pending: BTreeMap<String, PendingSend>,
}

impl Sync {
    pub fn new() -> Self {
        Self::default()
    }

    /// 用持久化快照恢复:游标与墓碑。pending 由调用方用 [`Self::restore_pending`] 回放。
    pub fn restore_cursor(&mut self, conv: &str, last_seq: i64, max_seq: i64) {
        let st = self.convs.entry(conv.to_owned()).or_default();
        st.last_seq = last_seq.max(0);
        st.max_seq = max_seq.max(last_seq);
    }

    pub fn restore_pending(&mut self, p: PendingSend) {
        self.pending.insert(p.cmid.clone(), p);
    }

    /// 从持久化快照恢复一条墓碑。
    ///
    /// 只需要 (conv, target_seq):墓碑回答的是"这条被撤回过,别复活",
    /// revoke_seq 只是审计信息,不参与判定。
    pub fn restore_tombstone(&mut self, conv: &str, target_seq: i64) {
        self.tombstones.insert((conv.to_owned(), target_seq));
    }

    /// 订阅一个会话。已有积压(max_seq > last_seq)时立即请求补拉。
    pub fn subscribe(&mut self, conv: &str) -> Vec<Effect> {
        let (broken, from) = {
            let st = self.convs.entry(conv.to_owned()).or_default();
            st.subscribed = true;
            // 如果之前未订阅,last_seq 可能落后于 max_seq:先补拉,别直接交付。
            let should_fetch = st.max_seq > st.last_seq && st.fetching_from.is_none();
            (st.cursor_broken, should_fetch.then_some(st.last_seq))
        };
        if broken {
            return vec![Effect::Reset];
        }
        match from {
            Some(from) => self.request_history(conv, from),
            None => Vec::new(),
        }
    }

    pub fn unsubscribe(&mut self, conv: &str) {
        if let Some(st) = self.convs.get_mut(conv) {
            st.subscribed = false;
            st.gap.clear();
            st.fetching_from = None;
        }
    }

    pub fn is_subscribed(&self, conv: &str) -> bool {
        self.convs.get(conv).is_some_and(|s| s.subscribed)
    }

    pub fn last_seq(&self, conv: &str) -> i64 {
        self.convs.get(conv).map_or(0, |s| s.last_seq)
    }

    pub fn max_seq(&self, conv: &str) -> i64 {
        self.convs.get(conv).map_or(0, |s| s.max_seq)
    }

    /// 收到推送。未订阅会话只推进 max_seq(用于未读),不交付正文。
    pub fn on_push(&mut self, push: Push) -> Vec<Effect> {
        let mut effects = Vec::new();
        if let Some(target) = push.revoke_target {
            // 墓碑先记,再按普通记录处理(撤回记录自己占 seq)。
            if self.tombstones.insert((push.record.conv.clone(), target)) {
                effects.push(Effect::RecordRevoked {
                    conv: push.record.conv.clone(),
                    target_seq: target,
                    revoke_seq: push.record.seq,
                });
            }
        }
        let rec = push.record;
        if rec.kind == Kind::ReadReceipt {
            // 已读回执不占 seq,也不该进消息流:只在订阅时交给宿主
            // (单聊"对方已读" UI),不改游标、不写本地消息库。
            let st = self.convs.entry(rec.conv.clone()).or_default();
            if st.subscribed {
                effects.push(Effect::ReadReceipt {
                    conv: rec.conv,
                    payload: rec.payload,
                });
            }
            return effects;
        }

        let conv = rec.conv.clone();
        let st = self.convs.entry(conv.clone()).or_default();
        st.max_seq = st.max_seq.max(rec.seq);
        if rec.seq <= st.last_seq {
            return effects; // I3:重复/过旧,直接丢
        }
        if !st.subscribed {
            // 未订阅:只记账,不缓存正文(订阅时会整体补拉)。
            //
            // 例外:conv_event 是会话级管理事件,必须交付 —— 否则「被拉进
            // 新群」永远收不到,客户端就不会去订阅这个群,群消息会在未订阅
            // 状态下被永久丢弃(只推进 max_seq,订阅时已过的消息也不会补)。
            // 交付但不推进 last_seq:订阅补拉会把这条再给一次,客户端按
            // seq 去重即可(conv_event 的处理本身是幂等的)。
            if rec.kind == Kind::ConvEvent {
                effects.push(Effect::Deliver(rec));
            }
            return effects;
        }
        let mut fetch_from = None;
        if rec.seq == st.last_seq + 1 {
            st.last_seq = rec.seq;
            effects.push(Effect::Deliver(rec));
        } else {
            // I2:缺口。只在缺口首次出现时请求补拉,避免重复请求。
            st.gap.entry(rec.seq).or_insert(rec);
            if st.fetching_from.is_none() && st.last_seq + 1 < st.gap_first() {
                fetch_from = Some(st.last_seq);
            }
        }
        // 释放 st 的借用后再 &mut self(用 if let,不再 expect after is_some)。
        if let Some(from) = fetch_from {
            return self.request_history(&conv, from);
        }
        let drained = self.drain_gap(&conv);
        effects.extend(drained);
        if effects.iter().any(|e| matches!(e, Effect::Deliver(_))) {
            effects.push(self.cursor(&conv));
        }
        effects
    }

    /// 补拉返回一页(已按 seq 升序)。返回连续交付批次与后续请求。
    pub fn on_history_page(
        &mut self,
        conv: &str,
        records: Vec<Record>,
        has_more: bool,
    ) -> Vec<Effect> {
        let mut effects = Vec::new();
        let mut need_fetch = None;
        let mut idle = false;
        let Some(before) = self.convs.get(conv).map(|st| st.last_seq) else {
            return effects;
        };
        {
            let st = self.convs.get_mut(conv).expect("convs 已在上面确认存在");
            st.fetching_from = None;
            // 只接受严格大于游标的记录;页面内按序尝试连接。
            for rec in records {
                if !rec.kind.has_seq() || rec.seq <= st.last_seq {
                    continue;
                }
                if rec.seq == st.last_seq + 1 {
                    st.last_seq = rec.seq;
                    effects.push(Effect::Deliver(rec));
                    st.gap.remove(&st.last_seq);
                } else {
                    st.gap.entry(rec.seq).or_insert(rec);
                }
            }
        }
        // 先交付已缓存的缺口记录(历史页可能刚好把缺口连上),再判断是否还需要补拉。
        let drained = self.drain_gap(conv);
        effects.extend(drained);
        if let Some(st) = self.convs.get(conv) {
            if st.last_seq != before {
                effects.push(Effect::Cursor {
                    conv: conv.to_owned(),
                    last_seq: st.last_seq,
                    max_seq: st.max_seq,
                });
            }
            if !st.gap.is_empty() || (has_more && st.last_seq < st.max_seq) {
                if st.last_seq == before && !has_more {
                    idle = true;
                } else {
                    need_fetch = Some(st.last_seq);
                }
            }
        }
        if idle {
            effects.push(Effect::HistoryIdle {
                conv: conv.to_owned(),
            });
        } else if let Some(from) = need_fetch {
            effects.extend(self.request_history(conv, from));
        }
        effects
    }

    /// 登记一次外发,并让适配层真正发送(重发时复用同一 cmid)。
    pub fn on_send(&mut self, p: PendingSend) -> Effect {
        let effect = Effect::SendStart {
            cmid: p.cmid.clone(),
            conv: p.conv.clone(),
        };
        self.pending.insert(p.cmid.clone(), p);
        effect
    }

    /// 发送确认。dup=true 表示命中去重,seq 是首次分配的值。
    pub fn on_send_ack(&mut self, cmid: &str, seq: i64, dup: bool) -> Vec<Effect> {
        // conv 必须在 remove 之前取出:push 不带 cmid,适配层靠 (conv,seq)
        // 把确认过的发送与稍后到达的推送对上。
        let conv = self
            .pending
            .remove(cmid)
            .map(|p| p.conv)
            .unwrap_or_default();
        vec![Effect::SendAcked {
            cmid: cmid.to_owned(),
            conv,
            seq,
            dup,
        }]
    }

    /// 发送失败。retryable=true:调用方必须用同一 cmid 原样重发。
    pub fn on_send_failed(&mut self, cmid: &str, retryable: bool) -> Vec<Effect> {
        if !retryable {
            self.pending.remove(cmid);
        }
        vec![Effect::SendFailed {
            cmid: cmid.to_owned(),
            retryable,
        }]
    }

    /// 待确认发送(重启后恢复用)。
    pub fn pending(&self) -> impl Iterator<Item = &PendingSend> {
        self.pending.values()
    }

    /// 服务端要求从零重同步:清游标与缓存,保留墓碑与 pending。
    pub fn reset_cursors(&mut self) -> Vec<Effect> {
        for st in self.convs.values_mut() {
            st.last_seq = 0;
            st.max_seq = 0;
            st.gap.clear();
            st.fetching_from = None;
            st.cursor_broken = false;
        }
        vec![Effect::Reset]
    }

    /// 墓碑查询(本地消息库合并撤回时用)。
    pub fn is_revoked(&self, conv: &str, target_seq: i64) -> bool {
        self.tombstones.contains(&(conv.to_owned(), target_seq))
    }

    fn cursor(&self, conv: &str) -> Effect {
        let st = &self.convs[conv];
        Effect::Cursor {
            conv: conv.to_owned(),
            last_seq: st.last_seq,
            max_seq: st.max_seq,
        }
    }

    fn request_history(&mut self, conv: &str, from: i64) -> Vec<Effect> {
        let st = self.convs.get_mut(conv).expect("conv exists");
        st.fetching_from = Some(from);
        vec![Effect::FetchHistory {
            conv: conv.to_owned(),
            from_seq: from,
            limit: HISTORY_PAGE_LIMIT,
        }]
    }

    fn drain_gap(&mut self, conv: &str) -> Vec<Effect> {
        let Some(st) = self.convs.get_mut(conv) else {
            return Vec::new();
        };
        let mut effects = Vec::new();
        while let Some(next) = st.gap.remove(&(st.last_seq + 1)) {
            st.last_seq = next.seq;
            effects.push(Effect::Deliver(next));
        }
        effects
    }
}

impl ConvState {
    fn gap_first(&self) -> i64 {
        self.gap.keys().next().copied().unwrap_or(i64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::Kind;

    fn rec(conv: &str, seq: i64) -> Record {
        Record {
            conv: conv.into(),
            seq,
            ts: 1_000 + seq,
            sender: 42,
            kind: Kind::Message,
            cmid: format!("cm-{seq}"),
            payload: vec![seq as u8],
        }
    }

    fn push(conv: &str, seq: i64) -> Push {
        Push {
            record: rec(conv, seq),
            revoke_target: None,
        }
    }

    fn delivered(effects: &[Effect]) -> Vec<i64> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::Deliver(r) => Some(r.seq),
                _ => None,
            })
            .collect()
    }

    fn fetch_requests(effects: &[Effect]) -> Vec<(String, i64)> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::FetchHistory { conv, from_seq, .. } => Some((conv.clone(), *from_seq)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn delivers_in_order() {
        let mut s = Sync::new();
        s.subscribe("c1");
        assert_eq!(delivered(&s.on_push(push("c1", 1))), vec![1]);
        assert_eq!(delivered(&s.on_push(push("c1", 2))), vec![2]);
        assert_eq!(s.last_seq("c1"), 2);
    }

    #[test]
    fn drops_duplicates_and_older() {
        let mut s = Sync::new();
        s.subscribe("c1");
        s.on_push(push("c1", 1));
        s.on_push(push("c1", 2));
        assert!(delivered(&s.on_push(push("c1", 2))).is_empty());
        assert!(delivered(&s.on_push(push("c1", 1))).is_empty());
        assert_eq!(s.last_seq("c1"), 2);
    }

    #[test]
    fn buffers_gap_and_requests_once() {
        let mut s = Sync::new();
        s.subscribe("c1");
        let effects = s.on_push(push("c1", 3));
        assert!(delivered(&effects).is_empty());
        assert_eq!(fetch_requests(&effects), vec![("c1".into(), 0)]);
        // 缺口期间的后续推送不再重复请求。
        let effects = s.on_push(push("c1", 4));
        assert!(fetch_requests(&effects).is_empty());
        assert_eq!(s.last_seq("c1"), 0, "缺口未填上,游标不得前进");
    }

    #[test]
    fn history_page_fills_gap_then_delivers_contiguous() {
        let mut s = Sync::new();
        s.subscribe("c1");
        s.on_push(push("c1", 3));
        s.on_push(push("c1", 4));
        let effects = s.on_history_page("c1", vec![rec("c1", 1), rec("c1", 2)], false);
        assert_eq!(delivered(&effects), vec![1, 2, 3, 4]);
        assert_eq!(s.last_seq("c1"), 4);
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, Effect::Cursor { last_seq: 4, .. }))
        );
    }

    #[test]
    fn empty_history_page_reports_idle() {
        let mut s = Sync::new();
        s.subscribe("c1");
        s.on_push(push("c1", 5));
        let effects = s.on_history_page("c1", vec![], false);
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, Effect::HistoryIdle { .. }))
        );
        assert_eq!(s.last_seq("c1"), 0);
    }

    #[test]
    fn unsubscribed_conv_event_is_delivered() {
        let mut s = Sync::new();
        let mut r = rec("c1", 3);
        r.kind = Kind::ConvEvent;
        let effects = s.on_push(Push {
            record: r,
            revoke_target: None,
        });
        // 交付,让客户端知道「被拉进群」并去订阅。
        assert_eq!(delivered(&effects).len(), 1);
        assert_eq!(s.last_seq("c1"), 0, "不推进游标:订阅补拉会再给一次");
        // 订阅后补拉(含这条):客户端按 seq 幂等。
        let effects = s.subscribe("c1");
        assert_eq!(fetch_requests(&effects), vec![("c1".into(), 0)]);
    }

    #[test]
    fn unsubscribed_only_tracks_max_seq() {
        let mut s = Sync::new();
        let effects = s.on_push(push("c1", 7));
        assert!(delivered(&effects).is_empty());
        assert_eq!(s.max_seq("c1"), 7);
        assert_eq!(s.last_seq("c1"), 0);
        // 订阅后从游标补拉,而不是把 7 直接交付(缺口没填上)。
        let effects = s.subscribe("c1");
        assert_eq!(fetch_requests(&effects), vec![("c1".into(), 0)]);
        assert!(delivered(&effects).is_empty());
    }

    #[test]
    fn read_receipt_does_not_advance_cursor() {
        let mut s = Sync::new();
        s.subscribe("c1");
        let mut r = rec("c1", 0);
        r.kind = Kind::ReadReceipt;
        let effects = s.on_push(Push {
            record: r,
            revoke_target: None,
        });
        // 回执走独立 Effect,不再混进 Deliver:宿主否则会把它当消息渲染。
        assert!(
            effects
                .iter()
                .any(|e| matches!(e, Effect::ReadReceipt { conv, .. } if conv == "c1"))
        );
        assert!(delivered(&effects).is_empty());
        assert_eq!(s.last_seq("c1"), 0);
    }

    #[test]
    fn revoke_marks_tombstone_before_delivering_record() {
        let mut s = Sync::new();
        s.subscribe("c1");
        s.on_push(push("c1", 1));
        let mut revoke = rec("c1", 2);
        revoke.kind = Kind::Revoke;
        let effects = s.on_push(Push {
            record: revoke,
            revoke_target: Some(1),
        });
        assert_eq!(delivered(&effects), vec![2]);
        assert!(effects.iter().any(|e| matches!(
            e,
            Effect::RecordRevoked {
                target_seq: 1,
                revoke_seq: 2,
                ..
            }
        )));
        assert!(s.is_revoked("c1", 1));
        assert!(!s.is_revoked("c1", 2));
    }

    #[test]
    fn send_ack_clears_pending() {
        let mut s = Sync::new();
        let p = PendingSend {
            cmid: "m1".into(),
            conv: "c1".into(),
            payload: vec![1],
        };
        let effects = s.on_send(p);
        assert_eq!(
            effects,
            Effect::SendStart {
                cmid: "m1".into(),
                conv: "c1".into()
            }
        );
        assert_eq!(s.pending().count(), 1);
        let effects = s.on_send_ack("m1", 9, false);
        assert_eq!(
            effects,
            vec![Effect::SendAcked {
                cmid: "m1".into(),
                conv: "c1".into(),
                seq: 9,
                dup: false
            }]
        );
        assert_eq!(s.pending().count(), 0);
    }

    #[test]
    fn retryable_send_failure_keeps_pending_for_resend() {
        let mut s = Sync::new();
        s.on_send(PendingSend {
            cmid: "m1".into(),
            conv: "c1".into(),
            payload: vec![1],
        });
        let effects = s.on_send_failed("m1", true);
        assert_eq!(
            effects,
            vec![Effect::SendFailed {
                cmid: "m1".into(),
                retryable: true
            }]
        );
        assert_eq!(
            s.pending().count(),
            1,
            "可重试失败必须保留 pending,用同一 cmid 重发"
        );

        s.on_send_failed("m1", false);
        assert_eq!(s.pending().count(), 0);
    }

    #[test]
    fn reset_clears_cursors_but_keeps_tombstones_and_pending() {
        let mut s = Sync::new();
        s.subscribe("c1");
        s.on_push(push("c1", 1));
        s.on_push(Push {
            record: rec("c1", 2),
            revoke_target: Some(1),
        });
        s.on_send(PendingSend {
            cmid: "m1".into(),
            conv: "c1".into(),
            payload: vec![1],
        });
        let effects = s.reset_cursors();
        assert_eq!(effects, vec![Effect::Reset]);
        assert_eq!(s.last_seq("c1"), 0);
        assert!(s.is_revoked("c1", 1), "墓碑不能因重同步丢失");
        assert_eq!(s.pending().count(), 1, "待发送不能因重同步丢失");
    }

    #[test]
    fn restore_cursor_then_history_connects() {
        let mut s = Sync::new();
        s.restore_cursor("c1", 5, 9);
        s.subscribe("c1");
        assert_eq!(
            fetch_requests(&s.subscribe("c1")),
            Vec::<(String, i64)>::new()
        );
        let effects = s.on_history_page("c1", vec![rec("c1", 6), rec("c1", 7)], true);
        assert_eq!(delivered(&effects), vec![6, 7]);
        let effects = s.on_history_page("c1", vec![rec("c1", 8), rec("c1", 9)], false);
        assert_eq!(delivered(&effects), vec![8, 9]);
        assert_eq!(s.last_seq("c1"), 9);
    }

    #[test]
    fn unknown_kind_still_occupies_seq() {
        let mut s = Sync::new();
        s.subscribe("c1");
        let mut r = rec("c1", 1);
        r.kind = Kind::Unknown("future_kind".into());
        let effects = s.on_push(Push {
            record: r,
            revoke_target: None,
        });
        assert_eq!(delivered(&effects), vec![1]);
        // 不认识的类型也要交付(渲染层降级),但 seq 纪律必须保持。
        assert_eq!(s.last_seq("c1"), 1);
    }
}
