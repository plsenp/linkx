-- conv 包的静态查询。
--
-- 参数一律用 sqlc.arg 显式命名:不写会生成 dollar_1 / Dollar_2 这种,
-- 读调用处时对不上语义。
--
-- 写接口统一返回受影响行数(:execrows),让调用方能区分
-- 「改成功了」和「这条记录本来就不在期望的状态」。

-- name: LoadMemberView :one
-- 一次往返拿到「会话状态 + 我的成员状态」。校验热路径只打这一条。
--
-- 用 LEFT JOIN 而不是两次查询:群存在但我不是成员(最常见的一种拒绝)
-- 也必须一次拿到,否则要多打一次库才能回 NOT_IN_GROUP。
--
-- member_state = 0 是哨兵值,表示没有任何成员记录。真实的 state 从 1 起,
-- 所以不用 pgtype 包装也不会混淆。
SELECT
    c.state                              AS conv_state,
    COALESCE(m.state, 0)::smallint        AS member_state,
    COALESCE(m.muted_until, 0)::bigint    AS muted_until,
    COALESCE(m.role, 0)::smallint         AS role
FROM conv c
LEFT JOIN conv_member m
       ON m.conv_id = c.conv_id AND m.uid = sqlc.arg(uid)
WHERE c.conv_id = sqlc.arg(conv_id);

-- name: LoadMemberViewWithBan :one
-- 群消息校验热路径的合并查询:一次往返同时拿到「会话/成员状态 + 是否封禁」。
--
-- 原实现先 IsBanned 再 LoadMemberView 两次串行点查;群消息是最高频的写
-- 路径,1 万 QPS 就是 2 万点查/s。合并后减半,且封禁语义与 IsBanned 完全
-- 一致(until_ts=0 永久,> now 临时未到期)。
--
-- 单聊路径不走这条:单聊不落 conv 表,只需要封禁判断。
SELECT
    c.state                              AS conv_state,
    COALESCE(m.state, 0)::smallint        AS member_state,
    COALESCE(m.muted_until, 0)::bigint    AS muted_until,
    COALESCE(m.role, 0)::smallint         AS role,
    EXISTS (
        SELECT 1 FROM user_ban b
         WHERE b.uid = sqlc.arg(uid)
           AND (b.until_ts = 0 OR b.until_ts > sqlc.arg(now_ms)::bigint)
    )                                     AS banned
FROM conv c
LEFT JOIN conv_member m
       ON m.conv_id = c.conv_id AND m.uid = sqlc.arg(uid)
WHERE c.conv_id = sqlc.arg(conv_id);

-- name: IsBanned :one
-- 封禁判断放在 SQL 里:until_ts = 0 永久,> now 临时未到期。
-- 已过期的行留着不删,作为历史,所以这里必须带时间条件。
SELECT EXISTS (
    SELECT 1 FROM user_ban
    WHERE uid = sqlc.arg(uid)
      AND (until_ts = 0 OR until_ts > sqlc.arg(now_ms))
) AS banned;

-- name: CreateConv :execrows
-- 已存在时不覆盖:重复建群返回 0 行,由调用方决定报错还是忽略。
--
-- name 允许空串(老调用方建群不带名字):客户端对空串显示「群聊」兜底。
-- 「没设」和「设成空」在库里是同一个值,不需要额外区分。
INSERT INTO conv (conv_id, state, name, created_ts)
VALUES (sqlc.arg(conv_id), 1, sqlc.arg(name), sqlc.arg(created_ts))
ON CONFLICT (conv_id) DO NOTHING;

-- name: DissolveConv :execrows
-- 只允许从「正常」转「已解散」,重复解散返回 0 行。
UPDATE conv
SET state = 2
WHERE conv_id = sqlc.arg(conv_id) AND state = 1;

-- name: AddMember :exec
-- 重新入群时把 state 拉回在群、并清掉禁言:禁言是针对「在群期间」的惩罚,
-- 不该被新一次加入继承。joined_ts 更新为本次入群时间。
INSERT INTO conv_member (conv_id, uid, role, state, muted_until, joined_ts)
VALUES (sqlc.arg(conv_id), sqlc.arg(uid), sqlc.arg(role), 1, 0, sqlc.arg(joined_ts))
ON CONFLICT (conv_id, uid) DO UPDATE
SET state       = 1,
    role        = EXCLUDED.role,
    muted_until = 0,
    joined_ts   = EXCLUDED.joined_ts;

-- name: RemoveMember :execrows
-- state: 2=主动退群 3=被踢。只对「当前在群」的行生效,重复退群返回 0 行。
UPDATE conv_member
SET state = sqlc.arg(state)
WHERE conv_id = sqlc.arg(conv_id) AND uid = sqlc.arg(uid) AND state = 1;

-- name: SetMute :execrows
-- until_ts 是截止时间戳。传 0 等价于解禁,不需要单独的 Unmute 语句。
UPDATE conv_member
SET muted_until = sqlc.arg(until_ts)
WHERE conv_id = sqlc.arg(conv_id) AND uid = sqlc.arg(uid) AND state = 1;

-- name: SetMemberRole :execrows
-- role <> $3 让「设成当前角色」返回 0 行:天然幂等,也不会在时间线上
-- 刷出「X 成为管理员」这种什么都没变的通知。
--
-- TransferOwner 用同一条语句两次:先把原群主降为成员,再把目标升为群主。
-- 顺序不能反 —— 库里有「每群最多一个在群群主」的部分唯一索引。
UPDATE conv_member
SET role = sqlc.arg(role)
WHERE conv_id = sqlc.arg(conv_id)
  AND uid = sqlc.arg(uid)
  AND state = 1
  AND role <> sqlc.arg(role);

-- name: BanUser :exec
INSERT INTO user_ban (uid, until_ts, reason, created_ts)
VALUES (sqlc.arg(uid), sqlc.arg(until_ts), sqlc.arg(reason), sqlc.arg(created_ts))
ON CONFLICT (uid) DO UPDATE
SET until_ts   = EXCLUDED.until_ts,
    reason     = EXCLUDED.reason,
    created_ts = EXCLUDED.created_ts;

-- name: UnbanUser :execrows
DELETE FROM user_ban WHERE uid = sqlc.arg(uid);

-- name: LoadActiveMembers :many
-- 推送的收件人:在群的人,不看角色、不看禁言。
--
-- 推送不关心「他能不能发」,只关心「他该不该收」—— 被禁言的人照样收消息,
-- 退了群/被踢的人不收。这两件事的判定条件不同,所以不复用 LoadMemberView。
--
-- 主键是 (conv_id, uid),这个查询走主键索引、结果天然按 uid 有序,
-- ORDER BY 只是为了把这一点写进契约,不带来额外排序。
SELECT uid
FROM conv_member
WHERE conv_id = sqlc.arg(conv_id) AND state = 1
ORDER BY uid;

-- ---- 群资料 ----
--
-- 资料(名称/头像/公告)存在 conv 表上;群主从 conv_member.role=2 取。
-- conv 表**没有** owner_uid 列 —— 它从一开始就不存在,群主只留 role 这一份
-- 真相,否则转让时要同时改两处,漏一处就会有两个答案。

-- name: LoadConvInfo :one
-- 群资料 + 当前在群人数。
--
-- member_count 只算 state=1:退群/被踢的行留着做审计,但「群里 N 人」不能
-- 把它们算进去。用标量子查询而不是 join + GROUP BY:资料只有一行,一次
-- 主键查询 + 两次索引扫描比聚合整张成员表便宜。
SELECT
    c.conv_id,
    c.name,
    c.avatar,
    c.announcement,
    c.created_ts,
    (SELECT count(*)::int
       FROM conv_member m
      WHERE m.conv_id = c.conv_id AND m.state = 1) AS member_count,
    COALESCE((SELECT m.uid
                FROM conv_member m
               WHERE m.conv_id = c.conv_id AND m.role = 2 AND m.state = 1), 0)::bigint AS owner_uid
FROM conv c
WHERE c.conv_id = sqlc.arg(conv_id);

-- name: UpdateConvInfo :execrows
-- 部分更新:三个字段各自可为 NULL,表示「这次不改它」。
--
-- 不能用「空串表示不改」:清空公告就是写空串,「不改」和「改成空」必须能
-- 区分,所以用 sqlc.narg 让 NULL 承载「这次不动这个字段」。
--
-- 只对正常状态的会话生效:已解散的群改资料没有意义。返回 0 行说明群已经
-- 不在正常状态(或被并发解散),由调用方判断。
UPDATE conv
SET name         = COALESCE(sqlc.narg(name)::text, name),
    avatar       = COALESCE(sqlc.narg(avatar)::text, avatar),
    announcement = COALESCE(sqlc.narg(announcement)::text, announcement)
WHERE conv_id = sqlc.arg(conv_id) AND state = 1;

-- name: ListMembers :many
-- 群成员列表。include_left=false 只返回在群的人(客户端展示);
-- true 返回已退群/被踢的行(管理视角,审计完整版本见 admin.ListMembers)。
--
-- 排序:群主/管理员在前,同级按入群时间、uid。顺序写进 SQL 而不是调用方 ——
-- 客户端直接按返回顺序渲染,把「群主在第一行」变成服务端契约。
SELECT uid, role, state, muted_until, joined_ts
FROM conv_member
WHERE conv_id = sqlc.arg(conv_id)
  AND (sqlc.arg(include_left)::bool OR state = 1)
ORDER BY role DESC, joined_ts, uid;
