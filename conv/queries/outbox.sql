-- outbox 的静态查询。
--
-- 写入永远发生在状态变更的同一个事务里(见 store.go),这里只提供
-- 两条读路径给 relay 用,以及 prune。

-- name: InsertOutbox :one
-- 由状态变更的写方法在事务内调用。返回 id:relay 用它派生 cmid,
-- 所以这条记录重投多少次都只会产生一个 seq。
INSERT INTO conv_outbox (conv_id, kind, payload, created_ts)
VALUES (sqlc.arg(conv_id), sqlc.arg(kind), sqlc.arg(payload), sqlc.arg(created_ts))
RETURNING id;

-- name: LoadUnsentOutbox :many
-- relay 的扫描。按 id 升序:同一会话的两次变更可能落在同一毫秒,
-- id 是唯一能保证写入顺序的值。
SELECT id, conv_id, kind, payload, created_ts, attempts, seq
FROM conv_outbox
WHERE sent_ts = 0
ORDER BY id
LIMIT sqlc.arg(batch);

-- name: LoadUnsentOutboxByConv :many
-- 同步投递用:管理接口在返回前把「这个会话所有未投递的记录」一次推完。
--
-- 为什么不是只推刚写的那一条:如果上一次的投递失败了(留给 relay 兜底),
-- 这次只推新的,新事件就会先于旧事件进入时间线。按 id 升序推整批,
-- 同会话的顺序由 outbox id 保证。
SELECT id, conv_id, kind, payload, created_ts, attempts, seq
FROM conv_outbox
WHERE sent_ts = 0 AND conv_id = sqlc.arg(conv_id)
ORDER BY id
LIMIT sqlc.arg(batch);

-- name: MarkOutboxSent :execrows
-- 带 sent_ts = 0 条件:并发的两个 relay 实例不会互相覆盖时间戳,
-- 后到的那个返回 0 行,什么也不改。
--
-- seq 是投递成功时拿到的会话内序号,记下来之后重投可以跳过 produce。
UPDATE conv_outbox
SET sent_ts = sqlc.arg(sent_ts), seq = sqlc.arg(seq), attempts = attempts + 1, last_error = ''
WHERE id = sqlc.arg(id) AND sent_ts = 0;

-- name: MarkOutboxFailed :exec
UPDATE conv_outbox
SET attempts = attempts + 1, last_error = sqlc.arg(last_error)
WHERE id = sqlc.arg(id);

-- name: PruneOutbox :execrows
-- 删已投递且超过保留期的记录。保留期至少要覆盖「最慢的补投」,
-- 否则一条长期失败的记录刚成功就被删掉了。
DELETE FROM conv_outbox
WHERE sent_ts > 0 AND sent_ts < sqlc.arg(before_ts);
