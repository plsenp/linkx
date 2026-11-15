-- conv_msg 的查询。
--
-- 批量写入不在这里:八个等长数组绑到 unnest,sqlc 推导不出来(和
-- pgstore 的 upsertConvSeq 同一个原因),写在 store.go 里直接走驱动。

-- name: LoadMsgRange :many
-- 倒序取一段历史。before_seq 用 math.MaxInt64 表示「从最新一条开始」,
-- 之后每次用上一页最后一条的 seq 继续。
--
-- 倒序而不是正序:客户端打开会话总是先看最新的,拉完再往上翻。
SELECT conv_id, seq, sender, kind, body, ts, raw_offset
FROM conv_msg
WHERE conv_id = sqlc.arg(conv_id) AND seq < sqlc.arg(before_seq)
ORDER BY seq DESC
LIMIT sqlc.arg(row_limit);

-- name: LoadMsg :one
SELECT conv_id, seq, sender, kind, body, ts, raw_offset
FROM conv_msg
WHERE conv_id = sqlc.arg(conv_id) AND seq = sqlc.arg(seq);

-- name: MaxMsgSeq :one
-- 会话当前的最大 seq。0 表示还没有消息(COALESCE 让空表也返回一行)。
SELECT COALESCE(MAX(seq), 0)::bigint AS max_seq
FROM conv_msg
WHERE conv_id = sqlc.arg(conv_id);
