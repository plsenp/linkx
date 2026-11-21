-- conv_seq 加分区归属:把「一个会话只有一个 seq 写者」从口头约定变成数据库能拦的约束。
--
-- 背景:linkx 的 seq 由 raw 分区的消费者分配,正确性依赖一条不变量 ——
-- 「同一个 conv 的所有 raw 记录永远落在同一个分区」。这条不变量由三件事
-- 共同保证:分区键(conv_id)、producer 的 partitioner、topic 的分区数。
-- 前两者是代码,最后一个是运维状态;它一旦漂移(改了分区数、换了 partitioner、
-- 或有人手工重建 topic),现有代码不会报错,只会安静地产生重复 seq。
--
-- 重复 seq 是消息身份冲突:下游按 (conv_id, seq) 去重,会把后到的那条静默吞掉。
-- 这正是 linkx 重写 imx 时要根除的那类故障,不能只靠文档约束。
--
-- 这一列让快照事务能发现它:每个 conv_seq 行记住上次写它的 raw 分区,
-- 别的分区来写就是冲突 —— 事务回滚,worker 放弃分区,进程退出。
-- 宁可停,也不要静默重号。
--
-- 可空:迁移前的旧行是 NULL,表示「分区未知」;第一次被某个分区写入时补上。
-- 这样滚动升级期间旧数据不会阻塞第一次快照。

BEGIN;

ALTER TABLE conv_seq ADD COLUMN IF NOT EXISTS partition integer;

COMMENT ON COLUMN conv_seq.partition IS
    '上一次写该行的 raw 分区号。NULL=迁移前的旧行;快照 upsert 用它检测「一个 conv 出现两个 writer」';

COMMIT;
