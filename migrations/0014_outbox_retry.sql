-- outbox 的退避与死信。
--
-- 背景:原实现里「任何 Send 错误都整轮停止、下一轮从同一条开始」,而
-- attempts 只增不读。一条永远失败的记录(比如 body 超过 broker 的
-- max.message.bytes、或 sequencer 持续拒绝)会让所有会话的 outbox 永久
-- 停摆,且表无限增长、没有任何告警信号。
--
-- 两个新列把重试变成有状态、有上界的:
--   next_attempt_ts  下一次允许重试的时间(指数退避);0 = 立即可试
--   dead_ts          放弃时间;>0 表示已进死信,不再重试
--
-- 死信不是删除:行留在表里供排查,由 prune 按保留期清理。relay 的扫描
-- 只取「未投递、未死信、已到重试时间」的行 —— 于是坏记录只会占自己那一行,
-- 不会再挡住后面的会话。

BEGIN;

ALTER TABLE conv_outbox ADD COLUMN IF NOT EXISTS next_attempt_ts bigint NOT NULL DEFAULT 0;
ALTER TABLE conv_outbox ADD COLUMN IF NOT EXISTS dead_ts bigint NOT NULL DEFAULT 0;

-- relay 扫描的索引:只关心 due 的行。把 next_attempt_ts 放在索引首列,
-- 退避中的行不会被扫到,扫描量与「到期的待投递行数」相关。
CREATE INDEX IF NOT EXISTS conv_outbox_due_idx
    ON conv_outbox (next_attempt_ts) WHERE sent_ts = 0 AND dead_ts = 0;

-- 死信行按 dead_ts 清理,单独一个部分索引避免全表扫。
CREATE INDEX IF NOT EXISTS conv_outbox_dead_idx
    ON conv_outbox (dead_ts) WHERE dead_ts > 0;

COMMENT ON COLUMN conv_outbox.next_attempt_ts IS
    '下一次允许重试的时间戳(指数退避);0=立即可试';
COMMENT ON COLUMN conv_outbox.dead_ts IS
    '放弃重试的时间戳;0=未死信。死信行保留供排查,由 prune 按保留期清理';

COMMIT;
