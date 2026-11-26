-- 会话状态:谁能往哪个会话发消息。
--
-- 这三张表是 ingress 业务校验的唯一权威来源。校验必须同步可读 —— 退群、
-- 禁言之后立刻发消息必须被拒,不能等消息流异步传播(那需要先给消息分配 seq
-- 再补偿,会在会话流里留下空洞)。
--
-- 因此状态变更走这里的事务,通知消息另行投影到时间线:状态是权威,消息是投影。
-- 这里的写入路径只能有一个(会话服务),否则读-写一致性无从谈起。
--
-- 只有群会话落 conv 表。单聊不建行:它的 conv_id 由双方 uid 推导
-- (p:<小uid>:<大uid>),发送者必须是其中一方,不需要额外状态。
--
-- 群主只有一份真相:conv_member.role = 2(在群的行)。conv 表**没有**
-- owner_uid 列 —— 两份拷贝在转让群主时必须同时改,漏一处就会有两个答案。
-- 「每个会话最多一个在群群主」由下面的部分唯一索引交给数据库守。
--
-- 注:原 0005_owner_unique.sql 的内容(删 owner_uid + 唯一索引)已并入本文件,
-- 编号 0005 不再使用,不要以为是漏了文件。项目在开发阶段,表结构以建表语句
-- 为最终形态,不做增量 ALTER。

BEGIN;

CREATE TABLE IF NOT EXISTS conv (
    conv_id    text     PRIMARY KEY,
    state      smallint NOT NULL DEFAULT 1,
    created_ts bigint   NOT NULL,
    -- 群资料。客户端会话列表/群详情要显示群名与头像,而 IM 之前只有 conv_id。
    -- 空串是合法值(没有名字的群显示"群聊"),所以不给 DEFAULT 之外的特殊语义。
    name         text NOT NULL DEFAULT '',
    avatar       text NOT NULL DEFAULT '',
    announcement text NOT NULL DEFAULT '',
    CONSTRAINT conv_state_valid   CHECK (state IN (1, 2)),
    CONSTRAINT conv_created_nonneg CHECK (created_ts >= 0)
);

COMMENT ON COLUMN conv.state IS '1=正常 2=已解散。解散后不接受新消息,但历史仍然可读';
COMMENT ON COLUMN conv.name IS '群名;空串表示未命名(客户端显示"群聊"兜底)';
COMMENT ON COLUMN conv.avatar IS '群头像 URL,空串表示用默认图标';
COMMENT ON COLUMN conv.announcement IS '群公告;空串表示无公告';

CREATE TABLE IF NOT EXISTS conv_member (
    conv_id     text     NOT NULL,
    uid         bigint   NOT NULL,
    role        smallint NOT NULL DEFAULT 0,
    state       smallint NOT NULL DEFAULT 1,
    muted_until bigint   NOT NULL DEFAULT 0,
    joined_ts   bigint   NOT NULL,
    PRIMARY KEY (conv_id, uid),
    CONSTRAINT conv_member_role_valid   CHECK (role IN (0, 1, 2)),
    CONSTRAINT conv_member_state_valid  CHECK (state IN (1, 2, 3)),
    CONSTRAINT conv_member_muted_nonneg CHECK (muted_until >= 0),
    CONSTRAINT conv_member_uid_pos      CHECK (uid > 0)
);

COMMENT ON COLUMN conv_member.role        IS '0=成员 1=管理员 2=群主';
COMMENT ON COLUMN conv_member.state       IS '1=在群 2=已退群 3=被踢。不删行是为了保留审计与重新入群的判断依据';
COMMENT ON COLUMN conv_member.muted_until IS '禁言截止的毫秒时间戳;0=未禁言。用截止时间而非布尔值,避免"到期了没人解禁"';

-- 「我是哪些群的成员」按 uid 查,主键 (conv_id, uid) 覆盖不到。
CREATE INDEX IF NOT EXISTS conv_member_uid_idx
    ON conv_member (uid) WHERE state = 1;

-- 「每个会话最多一个在群群主」交给数据库守:TransferOwner 是「先降后升」
-- 两步,顺序写反就会短暂出现两个群主;中间失败则会一个都没有。
-- 约束在语句边界检查(非 deferred),所以转让必须先降后升,顺序不能反。
CREATE UNIQUE INDEX IF NOT EXISTS conv_member_single_owner_idx
    ON conv_member (conv_id) WHERE role = 2 AND state = 1;

COMMENT ON INDEX conv_member_single_owner_idx IS
    '每个会话最多一个在群群主。退群/被踢的行(state<>1)不参与,所以历史群主可以有多条';

CREATE TABLE IF NOT EXISTS user_ban (
    uid        bigint NOT NULL PRIMARY KEY,
    until_ts   bigint NOT NULL DEFAULT 0,
    reason     text   NOT NULL DEFAULT '',
    created_ts bigint NOT NULL,
    CONSTRAINT user_ban_until_nonneg CHECK (until_ts >= 0)
);

COMMENT ON COLUMN user_ban.until_ts IS '0=永久;>now=临时封禁;<=now 且非 0=已过期。判断放在 SQL 里,避免各处重复写时间比较';

COMMIT;
