//! P0 spike:只为让 rusqlite(bundled)被真实链接进来,体积才有意义。

pub fn open_memory_db() -> rusqlite::Result<rusqlite::Connection> {
    let conn = rusqlite::Connection::open_in_memory()?;
    conn.execute_batch(
        "CREATE TABLE messages(conv TEXT NOT NULL, seq INTEGER NOT NULL, \
         ts INTEGER NOT NULL, sender INTEGER NOT NULL, kind TEXT NOT NULL, \
         content BLOB NOT NULL, text TEXT, PRIMARY KEY(conv, seq)) WITHOUT ROWID;
         CREATE INDEX messages_ts ON messages(ts);",
    )?;
    Ok(conn)
}
