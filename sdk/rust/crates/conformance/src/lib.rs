//! 契约用例 runner(内存驱动)。
//!
//! 用例在 `sdk/spec/conformance/*.json`,语言无关;这里把 JSON 翻译成
//! [`linkx_core::Sync`] / [`linkx_core::Session`] 的调用并断言效果。
//!
//! 为什么要 JSON 而不是直接抄 Rust 单测:
//!   - native 与 wasm 两个产物要跑**同一份**语义用例(parity),用例不能绑在某种语言的 API 上;
//!   - 后续 TS/其他绑定也能复用它,不必重写"缺口/重连"这些晦涩场景。

use std::path::PathBuf;

use linkx_core::{Effect, Kind, PendingSend, Push, Record, Sync};
use serde::Deserialize;

/// 用例目录(相对 workspace 根)。
pub const SPEC_DIR: &str = "../../../spec/conformance";

#[derive(Debug, Deserialize)]
struct Suite {
    /// 用例目录的描述,只用于人读;保留字段是为了让拼错的目录也能被 serde 校验。
    #[serde(default)]
    #[allow(dead_code)]
    description: String,
    cases: Vec<Case>,
}

#[derive(Debug, Deserialize)]
struct Case {
    name: String,
    ops: Vec<Op>,
    expect: Expect,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum Op {
    Subscribe {
        conv: String,
    },
    Unsubscribe {
        conv: String,
    },
    Push {
        conv: String,
        seq: i64,
        #[serde(default)]
        kind: Option<String>,
        #[serde(default)]
        revoke_target: Option<i64>,
    },
    History {
        conv: String,
        records: Vec<i64>,
        #[serde(default)]
        has_more: bool,
    },
    Send {
        cmid: String,
        conv: String,
    },
    Ack {
        cmid: String,
        seq: i64,
        #[serde(default)]
        dup: bool,
    },
    SendFailed {
        cmid: String,
        retryable: bool,
    },
    Reset,
}

#[derive(Debug, Default, Deserialize)]
struct Expect {
    #[serde(default)]
    deliver: Vec<i64>,
    #[serde(default)]
    fetch: Vec<FetchExpect>,
    #[serde(default)]
    revoked: Vec<RevokeExpect>,
    #[serde(default)]
    cursor: Option<CursorExpect>,
    #[serde(default)]
    max_seq: Option<i64>,
    #[serde(default)]
    pending: Option<usize>,
    /// 已读回执的数量。回执不占 seq、不进消息流,只能按条数断言。
    #[serde(default)]
    receipts: usize,
    #[serde(default)]
    reset: bool,
    #[serde(default)]
    idle: bool,
    #[serde(default)]
    send_acked: Vec<String>,
    #[serde(default)]
    send_failed: Vec<SendFailExpect>,
}

#[derive(Debug, PartialEq, Deserialize)]
struct FetchExpect {
    conv: String,
    from: i64,
}

#[derive(Debug, PartialEq, Deserialize)]
struct RevokeExpect {
    conv: String,
    target: i64,
    revoke: i64,
}

#[derive(Debug, Deserialize)]
struct CursorExpect {
    conv: String,
    last: i64,
}

#[derive(Debug, PartialEq, Deserialize)]
struct SendFailExpect {
    cmid: String,
    retryable: bool,
}

/// 单条用例的执行结果。
#[derive(Debug)]
pub struct CaseReport {
    pub name: String,
    pub error: Option<String>,
}

impl CaseReport {
    pub fn ok(&self) -> bool {
        self.error.is_none()
    }
}

/// 跑一份 suite JSON,返回每条用例的结果(不 fail-fast,便于一次看全)。
pub fn run_suite(json: &str) -> Result<Vec<CaseReport>, String> {
    let suite: Suite = serde_json::from_str(json).map_err(|e| format!("parse suite: {e}"))?;
    Ok(suite.cases.iter().map(run_case).collect())
}

/// 读取仓库内固定路径的 suite(测试与 CLI 共用)。
pub fn suite_path(name: &str) -> PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join(SPEC_DIR)
        .join(name)
}

fn run_case(case: &Case) -> CaseReport {
    match execute(case) {
        Ok(()) => CaseReport {
            name: case.name.clone(),
            error: None,
        },
        Err(err) => CaseReport {
            name: case.name.clone(),
            error: Some(err),
        },
    }
}

fn execute(case: &Case) -> Result<(), String> {
    let mut sync = Sync::new();
    let mut delivered = Vec::new();
    let mut fetched = Vec::new();
    let mut revoked = Vec::new();
    let mut reset = false;
    let mut idle = false;
    let mut acked = Vec::new();
    let mut failed = Vec::new();
    let mut receipts = 0usize;

    for op in &case.ops {
        let effects = match op {
            Op::Subscribe { conv } => sync.subscribe(conv),
            Op::Unsubscribe { conv } => {
                sync.unsubscribe(conv);
                Vec::new()
            }
            Op::Push {
                conv,
                seq,
                kind,
                revoke_target,
            } => {
                let kind = Kind::from_wire(kind.as_deref().unwrap_or(""));
                sync.on_push(Push {
                    record: record(conv, *seq, kind),
                    revoke_target: *revoke_target,
                })
            }
            Op::History {
                conv,
                records,
                has_more,
            } => sync.on_history_page(
                conv,
                records
                    .iter()
                    .map(|seq| record(conv, *seq, Kind::Message))
                    .collect(),
                *has_more,
            ),
            Op::Send { cmid, conv } => {
                let effect = sync.on_send(PendingSend {
                    cmid: cmid.clone(),
                    conv: conv.clone(),
                    payload: cmid.as_bytes().to_vec(),
                });
                vec![effect]
            }
            Op::Ack { cmid, seq, dup } => sync.on_send_ack(cmid, *seq, *dup),
            Op::SendFailed { cmid, retryable } => sync.on_send_failed(cmid, *retryable),
            Op::Reset => sync.reset_cursors(),
        };
        collect(
            effects,
            &mut delivered,
            &mut fetched,
            &mut revoked,
            &mut reset,
            &mut idle,
            &mut acked,
            &mut failed,
            &mut receipts,
        );
    }

    let exp = &case.expect;
    if delivered != exp.deliver {
        return Err(format!(
            "deliver: got {delivered:?}, want {:?}",
            exp.deliver
        ));
    }
    if fetched != exp.fetch {
        return Err(format!("fetch: got {fetched:?}, want {:?}", exp.fetch));
    }
    if revoked != exp.revoked {
        return Err(format!("revoked: got {revoked:?}, want {:?}", exp.revoked));
    }
    if reset != exp.reset {
        return Err(format!("reset flag: got {reset}, want {}", exp.reset));
    }
    if idle != exp.idle {
        return Err(format!("idle flag: got {idle}, want {}", exp.idle));
    }
    if acked != exp.send_acked {
        return Err(format!(
            "send_acked: got {acked:?}, want {:?}",
            exp.send_acked
        ));
    }
    if failed != exp.send_failed {
        return Err(format!(
            "send_failed: got {failed:?}, want {:?}",
            exp.send_failed
        ));
    }
    if let Some(cursor) = &exp.cursor {
        let got = sync.last_seq(&cursor.conv);
        if got != cursor.last {
            return Err(format!(
                "cursor {}: got {got}, want {}",
                cursor.conv, cursor.last
            ));
        }
    }
    if let Some(max_seq) = exp.max_seq {
        let got = sync.max_seq("c1");
        if got != max_seq {
            return Err(format!("max_seq: got {got}, want {max_seq}"));
        }
    }
    if receipts != exp.receipts {
        return Err(format!("receipts: got {receipts}, want {}", exp.receipts));
    }
    if let Some(pending) = exp.pending {
        let got = sync.pending().count();
        if got != pending {
            return Err(format!("pending: got {got}, want {pending}"));
        }
    }
    Ok(())
}

fn record(conv: &str, seq: i64, kind: Kind) -> Record {
    Record {
        conv: conv.to_owned(),
        seq,
        ts: 1_000 + seq,
        sender: 42,
        kind,
        cmid: format!("cm-{seq}"),
        payload: Vec::new(),
    }
}

#[allow(clippy::too_many_arguments)] // 断言收集器,参数就是各类期望的出口
fn collect(
    effects: Vec<Effect>,
    delivered: &mut Vec<i64>,
    fetched: &mut Vec<FetchExpect>,
    revoked: &mut Vec<RevokeExpect>,
    reset: &mut bool,
    idle: &mut bool,
    acked: &mut Vec<String>,
    failed: &mut Vec<SendFailExpect>,
    receipts: &mut usize,
) {
    for effect in effects {
        match effect {
            Effect::Deliver(r) => delivered.push(r.seq),
            Effect::FetchHistory { conv, from_seq, .. } => fetched.push(FetchExpect {
                conv,
                from: from_seq,
            }),
            Effect::RecordRevoked {
                conv,
                target_seq,
                revoke_seq,
            } => revoked.push(RevokeExpect {
                conv,
                target: target_seq,
                revoke: revoke_seq,
            }),
            Effect::Reset => *reset = true,
            Effect::HistoryIdle { .. } => *idle = true,
            Effect::SendAcked { cmid, seq, .. } => {
                // on_send 产生的 SendStart 才是"发出",这里只关心真正的 ack;
                // 约定 seq>0 视为服务端回执。
                if seq > 0 {
                    acked.push(cmid);
                }
            }
            Effect::SendFailed { cmid, retryable } => {
                failed.push(SendFailExpect { cmid, retryable })
            }
            Effect::ReadReceipt { .. } => *receipts += 1,
            Effect::SendStart { .. } | Effect::Cursor { .. } => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn l3_sync_contract_cases_pass() {
        let path = suite_path("sync.json");
        let json = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("read {}: {e}", path.display()));
        let reports = run_suite(&json).expect("parse suite");
        let failures: Vec<_> = reports.iter().filter(|r| !r.ok()).collect();
        assert!(
            failures.is_empty(),
            "{} case(s) failed: {:#?}",
            failures.len(),
            failures
        );
        assert!(
            reports.len() >= 15,
            "suite too small: {} cases",
            reports.len()
        );
    }
}
