-- sequencer 的静态查询。
--
-- 只有参数形状固定、sqlc 能推导出类型的语句放这里;批量 upsert 用的
-- `INSERT ... SELECT * FROM unnest($1::text[], $2::bigint[])` 无法被 sqlc
-- 参数化,留在 store.go 里直接走驱动(见 Snapshot)。
--
-- 参数用 sqlc.arg(...) 显式命名:默认会按列名生成(dollar_1 / max_ts),
-- 语义在调用方读起来是错的(max_ts 实际是 since / before)。

-- name: ClaimPartition :one
-- 单条语句内完成 epoch++ 并读出检查点。此后旧 owner 的快照事务因 epoch
-- 不匹配而被拒。
UPDATE seq_ckpt SET epoch = epoch + 1
WHERE partition = sqlc.arg(partition)
RETURNING epoch, raw_offset, raw_ts;

-- name: LoadConvSeq :many
-- 只返回已存在的会话;不存在的会话由调用方视为 0。
SELECT conv_id, last_seq FROM conv_seq
WHERE conv_id = ANY(sqlc.arg(ids)::text[]);

-- name: LoadDedupSegs :many
-- 按 end_offset 升序返回窗口内的段。max_ts 走 (partition, max_ts) 索引。
SELECT entries FROM seq_dedup_seg
WHERE partition = sqlc.arg(partition) AND max_ts >= sqlc.arg(since_ts)
ORDER BY end_offset;

-- name: AdvanceCheckpoint :execrows
-- 快照事务的栅栏:0 行受影响说明已有更新的 owner,整个事务回滚。
-- 条件用 <= 而不是 =,让同一 epoch 内的重试幂等。
UPDATE seq_ckpt SET raw_offset = sqlc.arg(raw_offset), raw_ts = sqlc.arg(raw_ts)
WHERE partition = sqlc.arg(partition)
  AND epoch = sqlc.arg(epoch)
  AND raw_offset <= sqlc.arg(raw_offset);

-- name: InsertDedupSeg :exec
-- 段以 (partition, end_offset) 唯一;重试同一 offset 时直接跳过。
INSERT INTO seq_dedup_seg (partition, end_offset, max_ts, entries)
VALUES (sqlc.arg(partition), sqlc.arg(end_offset), sqlc.arg(max_ts), sqlc.arg(entries))
ON CONFLICT DO NOTHING;

-- name: PruneDedupSegs :exec
-- 删掉整段都早于窗口的条目:max_ts < before 意味着段内所有 ts 都不可能再命中。
DELETE FROM seq_dedup_seg
WHERE partition = sqlc.arg(partition) AND max_ts < sqlc.arg(before_ts);

-- name: LoadEventDedup :many
-- 批量查非用户记录的持久去重键。key 是 sha256(conv,sender,cmid) 前 16 字节,
-- 与内存去重表同一个推导 —— 命中即返回原 seq,不再分配。
SELECT key, seq FROM seq_evt_dedup
WHERE key = ANY(sqlc.arg(keys)::bytea[]);

-- name: PruneEventDedup :execrows
-- 按保留期清理。保留期必须大于 outbox 的重试地平线,见 migrations/0011。
DELETE FROM seq_evt_dedup WHERE allocated_ts < sqlc.arg(before_ts);
