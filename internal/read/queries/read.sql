-- 已读位置的静态查询。
--
-- 三条业务的形状差别很大:MarkRead 是单行 upsert(高频写),
-- GetReads 是按 uid 集合取(单聊取两个),ListDialogs 是"我的会话 + 未读"
-- (join 四张表)。放一起是因为它们共享同一份 schema 与同一套事务边界。

-- name: MarkRead :one
-- 唯一一条"只前进不后退"的写。
--
-- GREATEST 是这条 SQL 的全部要点:多端并发上报时(平板读到 50、手机读到
-- 100,到达顺序不定),后到的 50 不能把位置拉回去。没有它,未读数会倒退,
-- 用户会看到红点重新出现 —— 那是最容易被当成 bug 的现象,而且极难复现。
--
-- updated_ts 只在真的前进时更新。重复上报同一个位置不应该刷"最后活跃
-- 时间",否则那个字段会被无意义的心跳变成假数据。
--
-- RETURNING 让调用方拿到落库后的真实值:它可能比请求的大(另一台设备
-- 已经读得更远),也可能小(被 clamp)。
INSERT INTO conv_read (conv_id, uid, last_seq, updated_ts)
VALUES (sqlc.arg(conv_id), sqlc.arg(uid), sqlc.arg(last_seq), sqlc.arg(updated_ts))
ON CONFLICT (conv_id, uid) DO UPDATE
SET last_seq = GREATEST(conv_read.last_seq, EXCLUDED.last_seq),
    updated_ts = CASE
        WHEN EXCLUDED.last_seq > conv_read.last_seq THEN EXCLUDED.updated_ts
        ELSE conv_read.updated_ts
    END
RETURNING conv_id, uid, last_seq, updated_ts;

-- name: GetReads :many
-- 按 uid 集合取。单聊取两个,群聊理论上可以取很多 —— 上限由服务端
-- 截断(见 read.Service 的 MaxQueryUIDs),因为"列出一个万人群的所有
-- 已读"不是这个接口的用途。
SELECT conv_id, uid, last_seq, updated_ts
FROM conv_read
WHERE conv_id = sqlc.arg(conv_id)
  AND uid = ANY(sqlc.arg(uids)::bigint[])
ORDER BY uid;

-- name: ListDialogs :many
-- 我的群会话与未读数,以及客户端列表要显示的群资料(名称/头像/人数/群主)。
--
-- 各张表各出一份数据:
--   conv_member → 我参加了哪些(且当前在群)
--   conv        → 会话还活着(解散的不该出现在列表里)+ 名称/头像
--   conv_member → 群主行(role=2)
--   conv_seq    → 会话到第几条
--   conv_read   → 我读到第几条
--
-- LEFT JOIN 而不是 INNER:一个刚建的群可能一条消息都没有(conv_seq 无行),
-- 一个从没打开过的会话没有 conv_read 行 —— 两种都该出现在列表里,
-- 未读数是 0 而不是"会话消失"。
--
-- GREATEST(..., 0) 是必需的,不是防御:MarkRead 不做 clamp(见那里的
-- 注释),所以 read 完全可能超过 conv_seq 这个还没追上的值。而 unread
-- 是直接显示给用户的数字,负数会让客户端画出很奇怪的东西。
--
-- owner_uid 从成员行的 role=2 取,不能读 conv.owner_uid —— 那一列从一开始就不存在
-- 就被删了(群主只留 role 这一份真相),真实库重放完全部 migration 后不存在。
-- 「每群最多一个在群群主」有部分唯一索引兜着,LEFT JOIN 不会把行数放大。
SELECT
    m.conv_id,
    c.name,
    c.avatar,
    COALESCE(o.uid, 0)::bigint AS owner_uid,
    (SELECT count(*)::int
       FROM conv_member cm
      WHERE cm.conv_id = m.conv_id AND cm.state = 1) AS member_count,
    COALESCE(s.last_seq, 0)::bigint AS last_seq,
    COALESCE(r.last_seq, 0)::bigint AS last_read_seq,
    GREATEST(COALESCE(s.last_seq, 0) - COALESCE(r.last_seq, 0), 0)::bigint AS unread
FROM conv_member m
JOIN conv c
  ON c.conv_id = m.conv_id AND c.state = 1
LEFT JOIN conv_member o
  ON o.conv_id = m.conv_id AND o.role = 2 AND o.state = 1
LEFT JOIN conv_seq s
  ON s.conv_id = m.conv_id
LEFT JOIN conv_read r
  ON r.conv_id = m.conv_id AND r.uid = m.uid
WHERE m.uid = sqlc.arg(uid) AND m.state = 1
  AND m.conv_id > sqlc.arg(after_conv)
ORDER BY m.conv_id
LIMIT sqlc.arg(row_limit);
