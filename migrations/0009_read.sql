-- 已读位置。per-(会话, 用户) 的一个整数:读到哪个 seq。
--
-- 它不属于消息流:不占 seq、不进 history、不进归档。原因是它和消息的
-- 生命周期完全不同 —— 消息是"发生过的事实",要留 5 年;已读位置是
-- "当前的指针",每天会被改写几十次,只有最新值有意义。
--
-- 放进消息流的代价是具体的:一条已读会产生一条消息,一个 1 万人的群
-- 每条消息都要 1 万条已读记录 —— 那不是在记录状态,是在制造流量。
CREATE TABLE IF NOT EXISTS conv_read (
    conv_id    text   NOT NULL,
    uid        bigint NOT NULL,
    -- last_seq 是"已经读到第几条",不是"这条读过了"。seq <= last_seq 全部已读。
    last_seq   bigint NOT NULL,
    -- updated_ts 只在位置**前进**时更新。重复上报同一个位置不应刷它,
    -- 否则"最后活跃时间"会被无意义的心跳刷成假数据。
    updated_ts bigint NOT NULL,
    PRIMARY KEY (conv_id, uid),
    CONSTRAINT conv_read_seq_nonneg CHECK (last_seq >= 0),
    CONSTRAINT conv_read_uid_pos    CHECK (uid > 0),
    CONSTRAINT conv_read_ts_nonneg  CHECK (updated_ts >= 0)
);

COMMENT ON TABLE conv_read IS
    'per-(conv, uid) 已读位置。单调前进,不退。不占 seq、不进归档。';

-- 不做 (uid, ...) 的反向索引:会话列表走 conv_member → conv_read 的
-- 顺序(先知道"我有哪些会话",再查每个的已读),用不上它。等真要做
-- "按最近活跃排序的会话列表"时再加,那时排序键也不一定是 updated_ts。
