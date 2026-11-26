//! 本地消息库(native 壳)。
//!
//! 为什么在 native 壳而不是 core:core 是 Sans-I/O 状态机,持久化是 I/O;
//! 而"交付即落库"要求写库与状态推进在同一个线程上顺序发生(native driver
//! 线程),这样不会出现"消息交给宿主了但库里没有"的窗口。
//!
//! 单文件 SQLite(不是设计稿里的两个文件):消息与游标经常在同一次事务语义
//! 里一起推进(收到消息 → 写消息 + 推进游标),拆两个文件就要两段提交,
//! 崩溃后会出现"消息在、游标没动"或反向的裂缝。一个文件、一个事务更简单。
//!
//! 谁在用:
//!   - driver 收到 `StoreCmd` 时调用 [`Store::apply`](同步写);
//!   - driver 收到本地查询请求(`QueryMessages/LocalStats/ClearLocal`)时
//!     直接调用这里的方法,不经过 core。
//!
//! 表结构见 [`SCHEMA`];版本用 `PRAGMA user_version` 管理,升级只做加法。

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, params, params_from_iter};

use linkx_core::control::{ClearLocalReq, QueryMessagesReq, StoreCmd, StoredMessage};

/// schema 版本。每次改表结构 +1,`migrate` 里按版本顺序补。
const SCHEMA_VERSION: i64 = 1;

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS msg (
  conv   TEXT    NOT NULL,
  seq    INTEGER NOT NULL,
  ts     INTEGER NOT NULL,
  sender INTEGER NOT NULL,
  kind   TEXT    NOT NULL DEFAULT '',
  cmid   TEXT    NOT NULL DEFAULT '',
  body   BLOB    NOT NULL,
  PRIMARY KEY (conv, seq)
);
CREATE INDEX IF NOT EXISTS msg_conv_ts ON msg (conv, ts);
CREATE INDEX IF NOT EXISTS msg_ts      ON msg (ts);
CREATE INDEX IF NOT EXISTS msg_sender  ON msg (sender, ts);
CREATE INDEX IF NOT EXISTS msg_cmid    ON msg (cmid) WHERE cmid <> '';

CREATE TABLE IF NOT EXISTS conv_state (
  conv     TEXT    PRIMARY KEY,
  last_seq INTEGER NOT NULL,
  max_seq  INTEGER NOT NULL,
  read_seq INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS tombstone (
  conv       TEXT    NOT NULL,
  target_seq INTEGER NOT NULL,
  revoke_seq INTEGER NOT NULL,
  PRIMARY KEY (conv, target_seq)
);

CREATE TABLE IF NOT EXISTS pending (
  cmid     TEXT    PRIMARY KEY,
  conv     TEXT    NOT NULL,
  body     BLOB    NOT NULL,
  created  INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);
"#;

/// 一次查询的结果。
pub struct QueryPage {
    pub records: Vec<StoredMessage>,
    pub has_more: bool,
    pub next_before_seq: i64,
    pub next_before_ts: i64,
}

/// 本地库统计。
pub struct Stats {
    pub msg_count: i64,
    pub conv_count: i64,
    pub pending_count: i64,
    pub db_bytes: i64,
}

pub struct Store {
    conn: Connection,
}

impl Store {
    /// 打开(不存在则创建)本地库。父目录会按需创建。
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir).map_err(|e| {
                rusqlite::Error::InvalidParameterName(format!("create store dir: {e}"))
            })?;
        }
        let conn = Connection::open(path)?;
        Self::init(conn)
    }

    /// 内存库:测试用。
    pub fn open_memory() -> rusqlite::Result<Self> {
        Self::init(Connection::open_in_memory()?)
    }

    fn init(conn: Connection) -> rusqlite::Result<Self> {
        // WAL 让"写消息"不阻塞"查历史";内存库不支持 WAL,忽略错误。
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        conn.pragma_update(None, "synchronous", "NORMAL")?;
        conn.busy_timeout(std::time::Duration::from_secs(2))?;
        conn.execute_batch(SCHEMA)?;
        let version: i64 = conn.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if version < SCHEMA_VERSION {
            // v1 只有建表;以后新版本在这里按 version 顺序补 ALTER。
            conn.pragma_update(None, "user_version", SCHEMA_VERSION)?;
        }
        Ok(Self { conn })
    }

    /// 执行一条存储指令。写失败只返回错误,由调用方决定是否上报 ——
    /// 不 panic:本地库损坏不应该把整个 SDK 拖死。
    pub fn apply(&mut self, cmd: &StoreCmd) -> rusqlite::Result<()> {
        match cmd {
            StoreCmd::PersistCursor {
                conv,
                last_seq,
                max_seq,
            } => {
                // 游标只前进:乱序到达的旧值不能把它拉回去。
                self.conn.execute(
                    "INSERT INTO conv_state (conv, last_seq, max_seq) VALUES (?1, ?2, ?3)
                     ON CONFLICT(conv) DO UPDATE SET
                        last_seq = MAX(last_seq, excluded.last_seq),
                        max_seq  = MAX(max_seq,  excluded.max_seq)",
                    params![conv, last_seq, max_seq],
                )?;
            }
            StoreCmd::PersistTombstone {
                conv,
                target_seq,
                revoke_seq,
            } => {
                self.conn.execute(
                    "INSERT OR REPLACE INTO tombstone (conv, target_seq, revoke_seq)
                     VALUES (?1, ?2, ?3)",
                    params![conv, target_seq, revoke_seq],
                )?;
            }
            StoreCmd::PersistPending {
                cmid,
                conv,
                content,
            } => {
                self.conn.execute(
                    "INSERT OR REPLACE INTO pending (cmid, conv, body, created, attempts)
                     VALUES (?1, ?2, ?3, ?4, 0)",
                    params![cmid, conv, content, now_ms()],
                )?;
            }
            StoreCmd::RemovePending { cmid } => {
                self.conn
                    .execute("DELETE FROM pending WHERE cmid = ?1", params![cmid])?;
            }
            StoreCmd::UpsertMsgs {
                conv,
                seq,
                ts,
                sender,
                kind,
                cmid,
                payload,
            } => {
                // 重投/补拉的重复交付在这里幂等:主键 (conv,seq) 覆盖写。
                self.conn.execute(
                    "INSERT INTO msg (conv, seq, ts, sender, kind, cmid, body)
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                     ON CONFLICT(conv, seq) DO UPDATE SET
                        ts = excluded.ts, sender = excluded.sender,
                        kind = excluded.kind, body = excluded.body",
                    params![conv, seq, ts, sender, kind, cmid, payload],
                )?;
            }
        }
        Ok(())
    }

    /// 查询消息。
    ///
    /// 分页:conv 内用 before_seq(seq 降序取);跨会话用 before_ts(ts 降序取)。
    /// 返回按时间升序 —— 与历史接口的约定一致,客户端拿到就能从上往下渲染。
    pub fn query(&self, q: &QueryMessagesReq) -> rusqlite::Result<QueryPage> {
        let limit = q.limit.clamp(1, 200);
        let mut where_parts: Vec<String> = Vec::new();
        let mut args: Vec<rusqlite::types::Value> = Vec::new();

        if !q.conv.is_empty() {
            where_parts.push("conv = ?".into());
            args.push(q.conv.clone().into());
            if q.before_seq > 0 {
                where_parts.push("seq < ?".into());
                args.push(q.before_seq.into());
            }
        } else if q.before_ts > 0 {
            where_parts.push("ts < ?".into());
            args.push(q.before_ts.into());
        }
        if q.ts_from > 0 {
            where_parts.push("ts >= ?".into());
            args.push(q.ts_from.into());
        }
        if q.ts_to > 0 {
            where_parts.push("ts < ?".into());
            args.push(q.ts_to.into());
        }
        if q.sender > 0 {
            where_parts.push("sender = ?".into());
            args.push(q.sender.into());
        }
        if !q.kind.is_empty() {
            where_parts.push("kind = ?".into());
            args.push(q.kind.clone().into());
        }
        if !q.query.is_empty() {
            // body 是 protobuf 字节;LIKE 对 CAST 成 TEXT 的正文做子串匹配,
            // 中文不受影响。扫描量由 limit 限制,大库下仍可能慢 —— 与设计
            // 文档一致的取舍:一期 LIKE,二期换 FTS。
            where_parts.push("CAST(body AS TEXT) LIKE ?".into());
            args.push(format!("%{}%", q.query).into());
        }

        let where_sql = if where_parts.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", where_parts.join(" AND "))
        };
        let order = if !q.conv.is_empty() {
            "ORDER BY seq DESC"
        } else {
            "ORDER BY ts DESC, conv, seq"
        };
        // 多取一条判断 has_more。
        let sql = format!(
            "SELECT conv, seq, ts, sender, kind, cmid, body FROM msg {where_sql} {order} LIMIT {}",
            limit + 1
        );
        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args.iter()), |row| {
            Ok(StoredMessage {
                conv: row.get(0)?,
                seq: row.get(1)?,
                ts: row.get(2)?,
                sender: row.get(3)?,
                kind: row.get(4)?,
                cmid: row.get(5)?,
                payload: row.get(6)?,
            })
        })?;
        let mut out: Vec<StoredMessage> = rows.collect::<rusqlite::Result<_>>()?;

        let has_more = out.len() as i32 > limit;
        if has_more {
            out.truncate(limit as usize);
        }
        let (next_before_seq, next_before_ts) = match out.last() {
            Some(last) if has_more => (last.seq, last.ts),
            _ => (0, 0),
        };
        // 查询按时间倒序取,返回前反转成升序(客户端从上往下渲染)。
        out.reverse();
        Ok(QueryPage {
            records: out,
            has_more,
            next_before_seq,
            next_before_ts,
        })
    }

    /// 统计:消息数、会话数、待发送数、库大小。
    pub fn stats(&self) -> rusqlite::Result<Stats> {
        let msg_count: i64 = self
            .conn
            .query_row("SELECT count(*) FROM msg", [], |r| r.get(0))?;
        let conv_count: i64 =
            self.conn
                .query_row("SELECT count(DISTINCT conv) FROM msg", [], |r| r.get(0))?;
        let pending_count: i64 = self
            .conn
            .query_row("SELECT count(*) FROM pending", [], |r| r.get(0))?;
        let page_count: i64 = self
            .conn
            .pragma_query_value(None, "page_count", |r| r.get(0))?;
        let page_size: i64 = self
            .conn
            .pragma_query_value(None, "page_size", |r| r.get(0))?;
        Ok(Stats {
            msg_count,
            conv_count,
            pending_count,
            db_bytes: page_count * page_size,
        })
    }

    /// 清理本地库。只删消息,不动游标/墓碑/待发送 —— 把游标清掉会让下次
    /// 重同步把已删的历史再拉回来。
    pub fn clear(&mut self, req: &ClearLocalReq) -> rusqlite::Result<i64> {
        let deleted = match req.scope {
            1 => self.conn.execute("DELETE FROM msg", [])?,
            2 => {
                if req.conv.is_empty() {
                    return Ok(0);
                }
                self.conn
                    .execute("DELETE FROM msg WHERE conv = ?1", params![req.conv])?
            }
            3 => {
                if req.before_ts <= 0 {
                    return Ok(0);
                }
                self.conn
                    .execute("DELETE FROM msg WHERE ts < ?1", params![req.before_ts])?
            }
            _ => 0,
        };
        Ok(deleted as i64)
    }

    /// 游标表里的记录数(测试/诊断用)。
    #[allow(dead_code)]
    pub fn conv_state_count(&self) -> rusqlite::Result<i64> {
        self.conn
            .query_row("SELECT count(*) FROM conv_state", [], |r| r.get(0))
    }

    /// 已落盘的游标(测试/诊断用)。
    #[allow(dead_code)]
    pub fn cursor(&self, conv: &str) -> rusqlite::Result<Option<(i64, i64)>> {
        self.conn
            .query_row(
                "SELECT last_seq, max_seq FROM conv_state WHERE conv = ?1",
                params![conv],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn msg(conv: &str, seq: i64, ts: i64, sender: i64, body: &[u8]) -> StoreCmd {
        StoreCmd::UpsertMsgs {
            conv: conv.into(),
            seq,
            ts,
            sender,
            kind: String::new(),
            cmid: String::new(),
            payload: body.to_vec(),
        }
    }

    #[test]
    fn upsert_is_idempotent_and_cursor_only_advances() {
        let mut s = Store::open_memory().unwrap();
        s.apply(&msg("c1", 1, 100, 7, b"a")).unwrap();
        s.apply(&msg("c1", 1, 100, 7, b"a")).unwrap(); // 重复交付
        s.apply(&StoreCmd::PersistCursor {
            conv: "c1".into(),
            last_seq: 5,
            max_seq: 9,
        })
        .unwrap();
        s.apply(&StoreCmd::PersistCursor {
            conv: "c1".into(),
            last_seq: 3,
            max_seq: 4,
        })
        .unwrap(); // 旧值不能拉回
        assert_eq!(s.cursor("c1").unwrap(), Some((5, 9)));
        assert_eq!(s.stats().unwrap().msg_count, 1);
    }

    #[test]
    fn query_by_conv_pages_backwards_and_returns_ascending() {
        let mut s = Store::open_memory().unwrap();
        for seq in 1..=5 {
            s.apply(&msg("c1", seq, 100 + seq, 7, b"x")).unwrap();
        }
        let page = s
            .query(&QueryMessagesReq {
                conv: "c1".into(),
                limit: 2,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            page.records.iter().map(|m| m.seq).collect::<Vec<_>>(),
            vec![4, 5]
        );
        assert!(page.has_more);
        assert_eq!(page.next_before_seq, 4);

        let page2 = s
            .query(&QueryMessagesReq {
                conv: "c1".into(),
                before_seq: page.next_before_seq,
                limit: 2,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(
            page2.records.iter().map(|m| m.seq).collect::<Vec<_>>(),
            vec![2, 3]
        );
    }

    #[test]
    fn query_across_convs_and_filters() {
        let mut s = Store::open_memory().unwrap();
        s.apply(&msg("c1", 1, 100, 7, b"hi")).unwrap();
        s.apply(&msg("c2", 1, 200, 8, b"yo")).unwrap();
        s.apply(&msg("c2", 2, 300, 7, b"hi")).unwrap();

        let all = s
            .query(&QueryMessagesReq {
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(all.records.len(), 3);
        assert_eq!(all.records.last().unwrap().ts, 300);

        let by_sender = s
            .query(&QueryMessagesReq {
                sender: 7,
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(by_sender.records.len(), 2);

        let search = s
            .query(&QueryMessagesReq {
                query: "hi".into(),
                limit: 10,
                ..Default::default()
            })
            .unwrap();
        assert_eq!(search.records.len(), 2);
    }

    #[test]
    fn pending_and_clear() {
        let mut s = Store::open_memory().unwrap();
        s.apply(&StoreCmd::PersistPending {
            cmid: "m1".into(),
            conv: "c1".into(),
            content: b"x".to_vec(),
        })
        .unwrap();
        assert_eq!(s.stats().unwrap().pending_count, 1);
        s.apply(&StoreCmd::RemovePending { cmid: "m1".into() })
            .unwrap();
        assert_eq!(s.stats().unwrap().pending_count, 0);

        s.apply(&msg("c1", 1, 100, 7, b"a")).unwrap();
        s.apply(&msg("c2", 1, 200, 7, b"b")).unwrap();
        let cleared = s
            .clear(&ClearLocalReq {
                scope: 2,
                conv: "c1".into(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(cleared, 1);
        // 清消息不动游标。
        assert_eq!(s.stats().unwrap().msg_count, 1);
    }
}
