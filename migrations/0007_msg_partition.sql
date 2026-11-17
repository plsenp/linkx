-- conv_msg 改成分区表:按 conv_id 哈希 64 分区。
--
-- 为什么是 HASH(conv_id) 而不是 RANGE(ts),见 store/PARTITIONING.md 第 2 节。
-- 一句话:所有读都是「会话 + seq 范围」,只有 conv_id 上的裁剪才有效;而按 ts
-- 分区会让主键变成 (conv_id, seq, ts),ON CONFLICT (conv_id, seq) 失效 ——
-- 去重是表契约(重复消费靠它),不能为了分区把它削弱。
--
-- 64 是押注:模数不能原地改,扩容要重建全表。撑到「90 天热数据 ≤ 5TB」,
-- 再大就按 conv 分库,不是加分区。按每会话每天 100 条估算,单分区约 2 亿行。
--
-- 这个文件只做结构变更,不新增表,所以不进 sqlc.yaml 的 schema 列表 ——
-- sqlc 只需要看懂 0006 的列定义,分区方式对生成的查询没有影响。
-- 新加的冷表在 0008。

BEGIN;

-- 1. 让位。rename 表不会连带 rename 索引,主键索引名是 schema 内唯一的,
--    不先挪开,下面建新表时会撞 conv_msg_pkey。
ALTER TABLE conv_msg RENAME TO conv_msg_old;
ALTER INDEX conv_msg_pkey RENAME TO conv_msg_old_pkey;

-- 2. 分区表本体。列定义与 0006 逐字一致 —— 迁移只该改存储方式,
--    不该顺手改语义。
CREATE TABLE conv_msg (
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
) PARTITION BY HASH (conv_id);

-- 3. 64 个分区。名字补零是为了 psql \d+ 里排序好看,没有功能含义。
DO $$
BEGIN
    FOR i IN 0..63 LOOP
        EXECUTE format(
            'CREATE TABLE conv_msg_p%s PARTITION OF conv_msg '
            'FOR VALUES WITH (MODULUS 64, REMAINDER %s)',
            lpad(i::text, 2, '0'), i);
    END LOOP;
END $$;

-- 4. 搬数据。空库上这是 no-op,存量库上是一次全表拷贝 —— 生产执行时要在
--    维护窗口跑,或者改成「建新表 + 双写 + 回填 + 切换」的三段式。当前项目
--    还没有存量,先按直白写法来。
INSERT INTO conv_msg SELECT * FROM conv_msg_old;

DROP TABLE conv_msg_old;

-- 5. 归档扫描用:(ts, conv_id) 上做 index-only scan 找出「某天有数据的会话」,
--    再按 conv_id 去重。没有它,归档器每轮扫全表 —— 6 亿行,一天一次也扛不住。
--    seq 放在末尾是为了让同一个 (ts, conv_id) 下的多行在索引里连续,减少回表。
CREATE INDEX conv_msg_ts_conv ON conv_msg (ts, conv_id, seq);

COMMENT ON TABLE conv_msg IS
    '消息历史,按 (conv_id, seq) 唯一。seq 由 sequencer 分配,会话内连续递增。'
    'HASH(conv_id) 64 分区:同一个会话的所有行落在同一个分区,唯一性是真全局唯一';

COMMENT ON INDEX conv_msg_ts_conv IS
    '归档扫描:「这个封存月里哪些会话有数据」。index-only scan 后按 conv_id 去重';

-- 注释不随 rename 保留到新表,重新挂一遍(与 0006 的文字一致)。
COMMENT ON COLUMN conv_msg.sender IS
    '发送者 uid。事件消息里是发起者(actor),不是被操作的人';
COMMENT ON COLUMN conv_msg.kind IS
    '空 = 用户消息;conv_event = 会话状态变更(body 是 linkx.conv.v1.ConvEvent)';
COMMENT ON COLUMN conv_msg.ts IS
    'sequencer 的时间包络(ms),单调不降。展示顺序用它,不用 raw 的写入时间';
COMMENT ON COLUMN conv_msg.stored_ts IS
    '落库时间。ts 与它的差值是消费延迟,监控用';

COMMIT;
