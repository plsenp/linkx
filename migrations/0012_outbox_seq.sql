-- conv_outbox 记录投递成功后拿到的 seq。
--
-- 为什么需要它:relay 的「投递 → 标记 sent」不是原子的。如果 Send 成功
-- (事件已经进了 raw、拿到了 seq N)但标记 sent 失败,下一轮 relay 会重投
-- 同一个 cmid —— sequencer 的持久去重(seq_evt_dedup)会让它拿回同一个 N,
-- 但如果 relay 能把 N 记下来,它连 produce 都不必再做:
--
--   seq > 0  → 这条已经定序过,只需要补一次 MarkOutboxSent
--   seq = 0  → 从未成功投递(或成功但没来得及记录),按正常路径投递
--
-- 它不替代 sequencer 的持久去重(那才是正确性保证),只是把常见路径的
-- 重复 produce 消掉,并让运维能从 outbox 直接看到「这条事件拿到了第几号」。
--
-- 0 是哨兵值:真实 seq 从 1 开始(见 conv_msg_seq_pos 约束)。
BEGIN;

ALTER TABLE conv_outbox ADD COLUMN IF NOT EXISTS seq bigint NOT NULL DEFAULT 0;

COMMENT ON COLUMN conv_outbox.seq IS
    '投递成功后拿到的会话内 seq;0=尚未成功定序。用于重投时跳过重复 produce';

COMMIT;
