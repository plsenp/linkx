-- linkx sequencer 的持久状态。
--
-- 三张表的分工:
--   seq_ckpt      每个 raw 分区的检查点与 epoch 栅栏,必须按分区数预先 seed
--   conv_seq      每个会话已分配到的最大 seq,快照事务里 upsert
--   seq_dedup_seg 去重表的分段快照,窗口外的段由 Snapshot 事务顺手删除
--
-- 时间统一用 int64 毫秒(unix epoch),与 Kafka 的 LogAppendTime 对齐。

BEGIN;

CREATE TABLE IF NOT EXISTS seq_ckpt (
    partition  integer PRIMARY KEY,
    epoch      bigint  NOT NULL DEFAULT 0,
    raw_offset bigint  NOT NULL DEFAULT 0,
    raw_ts     bigint  NOT NULL DEFAULT 0,
    CONSTRAINT seq_ckpt_offset_nonneg CHECK (raw_offset >= 0),
    CONSTRAINT seq_ckpt_ts_nonneg     CHECK (raw_ts >= 0)
);

COMMENT ON COLUMN seq_ckpt.epoch      IS '每次 Claim 时 +1;旧 owner 的快照因 epoch 不匹配被拒';
COMMENT ON COLUMN seq_ckpt.raw_offset IS '下一条待消费的 raw offset;此前的输出已全部被 kafka-seq 确认';
COMMENT ON COLUMN seq_ckpt.raw_ts     IS '该 offset 处的时间包络(单调不降),用于算去重窗口下界';

CREATE TABLE IF NOT EXISTS conv_seq (
    conv_id  text   PRIMARY KEY,
    last_seq bigint NOT NULL,
    CONSTRAINT conv_seq_last_nonneg CHECK (last_seq >= 0)
);

COMMENT ON TABLE conv_seq IS
    '会话的最后分配 seq。会话活跃期删除行会导致 seq 回退,只能在下游确认会话终止后归档';

CREATE TABLE IF NOT EXISTS seq_dedup_seg (
    partition  integer NOT NULL,
    end_offset bigint  NOT NULL,
    max_ts     bigint  NOT NULL,
    entries    bytea   NOT NULL,
    PRIMARY KEY (partition, end_offset),
    CONSTRAINT seq_dedup_entries_aligned CHECK (length(entries) % 32 = 0)
);

COMMENT ON COLUMN seq_dedup_seg.end_offset IS '该段覆盖到的 raw offset(不含),与 Snapshot.RawOffset 同义';
COMMENT ON COLUMN seq_dedup_seg.entries    IS '32 字节定长条目:key(16) | seq(8) | ts(8),大端;长度必须是 32 的倍数';

-- LoadDedupSegs 的过滤条件是 (partition, max_ts >= since)、排序是 end_offset;
-- 主键已经覆盖排序,下面的索引覆盖过滤以及 Snapshot 里的 prune。
CREATE INDEX IF NOT EXISTS seq_dedup_seg_partition_max_ts_idx
    ON seq_dedup_seg (partition, max_ts);

COMMIT;
