-- 消息历史。
--
-- store 消费 kafka-seq,把每条记录按 (conv_id, seq) 落进来。这张表是
-- 「会话里发生过什么」的唯一权威 —— 客户端拉历史、pusher 补推送都读它。
--
-- 主键选 (conv_id, seq) 而不是自增 id,因为:
--   * seq 是 sequencer 分配的会话内序号,天然去重 —— 重复消费同一条
--     记录会撞主键,不需要额外的幂等表;
--   * 按 seq 范围查历史就是主键范围扫描,不用二级索引;
--   * seq 的顺序就是时间线顺序,与客户端渲染一致。
--
-- 注意 seq 只在会话内唯一,不是全局唯一。跨会话比较 seq 没有意义。

BEGIN;

CREATE TABLE IF NOT EXISTS conv_msg (
    conv_id    text   NOT NULL,
    seq        bigint NOT NULL,
    sender     bigint NOT NULL,
    kind       text   NOT NULL DEFAULT '',
    body       bytea  NOT NULL,
    ts         bigint NOT NULL,
    raw_offset bigint NOT NULL,
    stored_ts  bigint NOT NULL,
    PRIMARY KEY (conv_id, seq),
    CONSTRAINT conv_msg_seq_pos        CHECK (seq > 0),
    CONSTRAINT conv_msg_raw_off_nonneg CHECK (raw_offset >= 0),
    CONSTRAINT conv_msg_ts_nonneg      CHECK (ts >= 0)
);

COMMENT ON TABLE conv_msg IS
    '消息历史,按 (conv_id, seq) 唯一。seq 由 sequencer 分配,会话内连续递增';

COMMENT ON COLUMN conv_msg.sender IS
    '发送者 uid。事件消息里是发起者(actor),不是被操作的人';

COMMENT ON COLUMN conv_msg.kind IS
    '空 = 用户消息;conv_event = 会话状态变更(body 是 linkx.conv.v1.ConvEvent)';

COMMENT ON COLUMN conv_msg.ts IS
    'sequencer 的时间包络(ms),单调不降。展示顺序用它,不用 raw 的写入时间';

COMMENT ON COLUMN conv_msg.stored_ts IS
    '落库时间。ts 与它的差值是消费延迟,监控用';

-- 「这个会话有多少条消息」「最大 seq 是多少」走主键末尾即可,
-- 不需要额外索引。按时间拉历史也用不上索引 —— 时间线就是 seq 顺序。

COMMIT;
