-- 非用户记录(conv_event / revoke / 未来的 card_update)的**持久去重表**。
--
-- 背景:sequencer 的内存去重表是按时间窗(默认 5 分钟)淘汰的,这对客户端
-- 消息足够(客户端重试窗口 3s/15s/60s),但**对 outbox 事件不够**:
-- outbox 行只会在投递成功后被标记 sent,失败行会一直重试 —— 如果「Send 成功
-- 但 MarkOutboxSent 失败/进程崩溃」,重试可能发生在 5 分钟之后,此时内存去重
-- 已经过期,同一个 cmid 会拿到**第二个 seq**,时间线里出现两条同样的事件。
--
-- 所以 kind != "" 的记录除了内存去重表,还要有一份持久映射:
--   key = sha256(conv, sender, cmid) 的前 16 字节(与内存去重同一个键)
--   重试命中 → 直接返回原 seq,不再 emit。
--
-- 为什么存 hash 而不是原文:cmid 长度没有上限(客户端生成),存原文会让
-- 主键无界;hash 固定 16B,且与内存表的键完全一致(同一套推导)。
--
-- 保留期:由 worker 的 EventDedupRetain 控制(默认 7 天,必须大于 outbox 的
-- 重试地平线 24h)。超出保留期的重试仍可能拿到新 seq —— 那是「一条事件在
-- outbox 里积压超过 7 天」的运维事故,由 attempts/last_error 告警兜底。
BEGIN;

CREATE TABLE IF NOT EXISTS seq_evt_dedup (
    key          bytea  PRIMARY KEY,
    seq          bigint NOT NULL,
    allocated_ts bigint NOT NULL,
    CONSTRAINT seq_evt_dedup_key_len   CHECK (octet_length(key) = 16),
    CONSTRAINT seq_evt_dedup_seq_pos   CHECK (seq > 0),
    CONSTRAINT seq_evt_dedup_ts_nonneg CHECK (allocated_ts >= 0)
);

COMMENT ON TABLE seq_evt_dedup IS
    'kind != "" 记录的持久去重:跨过内存窗口的事件重试仍拿回原 seq';

-- 按保留期清理。单列索引足够:清理是范围删除,查询是主键点查。
CREATE INDEX IF NOT EXISTS seq_evt_dedup_ts_idx ON seq_evt_dedup (allocated_ts);

COMMIT;
