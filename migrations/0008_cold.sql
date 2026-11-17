-- 冷存储的三张表。设计见 store/PARTITIONING.md 第 5 节。
--
-- 冷数据本体不在 PG 里:归档对象（每会话每月一个 jsonl.zst）在对象存储。
-- 这里只留「哪个对象覆盖哪段 seq」和「哪些已经被清理」,以及导出任务。
--
-- 与前缀 0007 分开的原因:0007 是纯结构变更（分区化）,sqlc 不需要看;
-- 这个文件新增表,必须进 sqlc.yaml 的 schema 列表才能生成查询代码。

BEGIN;

-- 活着的归档对象目录。一行 = 一个对象。
--
-- 主键 (conv_id, from_seq) 而不是 object_key:查询永远是「这个会话里
-- seq 小于 X 的对象」,从行数最少的那个会话维度切进去最快。object_key
-- 是布局细节,让它当主键等于把 key 命名规则钉进索引。
CREATE TABLE IF NOT EXISTS conv_msg_cold_index (
    conv_id     text   NOT NULL,
    from_seq    bigint NOT NULL,
    to_seq      bigint NOT NULL,
    from_ts     bigint NOT NULL,
    to_ts       bigint NOT NULL,
    object_key  text   NOT NULL,
    rows        bigint NOT NULL,
    bytes       bigint NOT NULL,
    created_at  bigint NOT NULL,
    PRIMARY KEY (conv_id, from_seq),
    CONSTRAINT cold_index_seq_order  CHECK (from_seq <= to_seq),
    CONSTRAINT cold_index_ts_order   CHECK (from_ts  <= to_ts),
    CONSTRAINT cold_index_rows_pos   CHECK (rows > 0)
);

COMMENT ON TABLE conv_msg_cold_index IS
    '活着的归档对象目录。一行 = 一个会话一个月（迟到行会多出一行）';

COMMENT ON COLUMN conv_msg_cold_index.from_seq IS
    '对象内最小 seq。与 to_seq 一起定义这个对象覆盖的闭区间';

-- 「已清理」的水位。一行 = 一个会话。
--
-- 存在的唯一目的:把「没有更早的消息了」和「有,但已经过 5 年删掉了」区分开。
-- 前者回 OLDER_STATE_NONE(客户端停止翻页),后者回 OLDER_STATE_EXPIRED
-- （客户端显示「历史已过期」而不是「到底了」）。这两种体验不一样。
CREATE TABLE IF NOT EXISTS conv_msg_cold_floor (
    conv_id           text   PRIMARY KEY,
    purged_before_seq bigint NOT NULL,
    purged_before_ts  bigint NOT NULL,
    updated_at        bigint NOT NULL
);

COMMENT ON TABLE conv_msg_cold_floor IS
    '冷数据清理水位。seq ≤ purged_before_seq 的数据存在过、已按保留期删除';

-- 导出任务。一行 = 一次客户端冷读请求。
--
-- 这张表跟前两张有本质区别:那两张是账本,行数随会话和历史增长;
-- 这张是临时状态,READY 的行 7 天后删（连带对象）、FAILED 的 1 天后删,
-- 表里永远只装「进行中 + 最近一小段」,不会长大。
--
-- status 用 smallint 而不是 enum:enum 加值要 ALTER TYPE,而这张表的
-- 状态机只会往「更多状态」方向演进,不值得为它引入类型管理。
CREATE TABLE IF NOT EXISTS conv_msg_cold_export (
    task_id          text     PRIMARY KEY,
    conv_id          text     NOT NULL,
    uid              bigint   NOT NULL,
    direction        smallint NOT NULL,
    anchor_seq       bigint   NOT NULL,
    max_msgs         int      NOT NULL,
    status           smallint NOT NULL,
    object_key       text     NOT NULL DEFAULT '',
    rows             bigint   NOT NULL DEFAULT 0,
    bytes            bigint   NOT NULL DEFAULT 0,
    first_seq        bigint   NOT NULL DEFAULT 0,
    last_seq         bigint   NOT NULL DEFAULT 0,
    has_more_cold    boolean  NOT NULL DEFAULT false,
    token            text     NOT NULL DEFAULT '',
    token_expires_at bigint   NOT NULL DEFAULT 0,
    object_expires_at bigint  NOT NULL DEFAULT 0,
    attempts         int      NOT NULL DEFAULT 0,
    error            text     NOT NULL DEFAULT '',
    created_at       bigint   NOT NULL,
    updated_at       bigint   NOT NULL,
    CONSTRAINT cold_export_dir     CHECK (direction IN (1, 2)),
    CONSTRAINT cold_export_status  CHECK (status BETWEEN 0 AND 3),
    CONSTRAINT cold_export_msgs    CHECK (max_msgs > 0)
);

COMMENT ON TABLE conv_msg_cold_export IS
    '冷读导出任务。临时状态表,行会被定期清理,不是审计账本';

COMMENT ON COLUMN conv_msg_cold_export.status IS
    '0=PENDING 1=RUNNING 2=READY 3=FAILED';

COMMENT ON COLUMN conv_msg_cold_export.updated_at IS
    '兼作租约:RUNNING 且超过 5 分钟没更新,视为 worker 崩溃,可被重置回 PENDING';

COMMENT ON COLUMN conv_msg_cold_export.token IS
    '下载令牌。只证明「这张票属于这个任务」,不证明「你是谁」——下载端点仍按 uid 做成员校验';

-- worker 的队列扫描。部分索引把「已终结的任务」排除在外:这张表里绝大多数
-- 行最终都是 READY,全表索引会让我们每次抢任务都扫过一堆已完成的行。
CREATE INDEX IF NOT EXISTS conv_msg_cold_export_queue
    ON conv_msg_cold_export (status, updated_at)
    WHERE status IN (0, 1);

-- 去重窗口:同一 (conv, uid) 最近 10 分钟内的任务。CreateExport 先查这里,
-- 命中就直接返回旧任务,防止客户端重试/双击刷出一堆等价任务。
CREATE INDEX IF NOT EXISTS conv_msg_cold_export_dedup
    ON conv_msg_cold_export (conv_id, uid, created_at DESC);

COMMIT;
