//! 插入 1000 条、按会话分页查一次,证明"库真的被用了",不做性能结论。
fn main() -> rusqlite::Result<()> {
    let conn = linkx_spike_sqlite_size::open_memory_db()?;
    let tx = conn.unchecked_transaction()?;
    for i in 0..1000i64 {
        tx.execute(
            "INSERT INTO messages(conv, seq, ts, sender, kind, content, text) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            (format!("c{}", i % 10), i, 1700000000000 + i, i % 7, "", vec![0u8; 64], Some(format!("消息 {i}"))),
        )?;
    }
    tx.commit()?;
    let mut stmt = conn.prepare("SELECT seq, text FROM messages WHERE conv = ?1 ORDER BY seq DESC LIMIT 20")?;
    let rows: i64 = stmt.query_map(["c1"], |r| r.get::<_, i64>(0))?.count() as i64;
    println!("rows={rows}");
    Ok(())
}
