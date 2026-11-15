-- 成员变更的 outbox。
--
-- 状态的写入和事件的投递不能是同一个事务:一个在 PG,一个在 Kafka。
-- 用 outbox 把它们接起来 —— 状态变更与事件记录在同一个本地事务里提交,
-- relay 再从表里投递到 raw。崩溃时只有两种结果:
--
--   事务没提交:状态没变,也没有事件(正确);
--   事务已提交:状态变了,事件在表里,relay 会补投(正确)。
--
-- 「状态没变但事件发了」不可能:事件和状态在同一个事务,状态先写。
--
-- 反过来「事件丢了」也不可能:投递失败只是 sent_ts 一直为 0,
-- relay 会无限重试。重复投递是安全的 —— cmid 由 id 派生,sequencer 去重。

BEGIN;

CREATE TABLE IF NOT EXISTS conv_outbox (
    id         bigserial PRIMARY KEY,
    conv_id    text     NOT NULL,
    kind       smallint NOT NULL,
    payload    bytea    NOT NULL,
    created_ts bigint   NOT NULL,
    sent_ts    bigint   NOT NULL DEFAULT 0,
    attempts   integer  NOT NULL DEFAULT 0,
    last_error text     NOT NULL DEFAULT '',
    CONSTRAINT conv_outbox_kind_pos        CHECK (kind > 0),
    CONSTRAINT conv_outbox_attempts_nonneg CHECK (attempts >= 0),
    CONSTRAINT conv_outbox_sent_nonneg     CHECK (sent_ts >= 0)
);

-- relay 只扫未投递的。WHERE sent_ts = 0 的部分索引让这个扫描与
-- 表的总大小无关 —— 已投递的记录会一直留着直到被 prune。
--
-- 排序用 id 而不是 created_ts:同一个会话的两次变更可能落在同一毫秒,
-- id 是唯一能保证「写入顺序」的值。
CREATE INDEX IF NOT EXISTS conv_outbox_unsent_idx
    ON conv_outbox (id) WHERE sent_ts = 0;

-- prune 按 sent_ts 删,单独一个索引,避免全表扫。
CREATE INDEX IF NOT EXISTS conv_outbox_sent_idx
    ON conv_outbox (sent_ts) WHERE sent_ts > 0;

COMMENT ON COLUMN conv_outbox.payload IS
    'linkx.conv.v1.ConvEvent 的 protobuf 编码。relay 原样作为 raw 的 body 投递';
COMMENT ON COLUMN conv_outbox.sent_ts IS
    '投递成功的时间戳;0 表示待投递。重复投递不会产生两条消息:cmid = evt-<id>';
COMMENT ON COLUMN conv_outbox.last_error IS
    '最近一次投递失败的原因。成功投递时清空';

COMMIT;
