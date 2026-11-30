-- 导出任务去重:唯一索引 + 清理历史重复。
--
-- 原实现是 findRecent 查询后 INSERT(TOCTOU):并发创建等价任务(客户端重试、
-- 双击、断线重连)会各建一条,内容确定、无数据损坏,但重复计算与 token 覆盖
-- 是实打实的浪费。唯一索引把去重挡在数据库层。
--
-- 先清重复(保留最新一条),否则 CREATE UNIQUE INDEX 在存量库上会失败。
BEGIN;

-- 只对「进行中」的任务去重:已完成/失败的任务允许用户重新导出(参数相同)。
DELETE FROM conv_msg_cold_export a
 USING conv_msg_cold_export b
 WHERE a.task_id <> b.task_id
   AND a.conv_id    = b.conv_id
   AND a.uid        = b.uid
   AND a.direction  = b.direction
   AND a.anchor_seq = b.anchor_seq
   AND a.max_msgs   = b.max_msgs
   AND a.status IN (0, 1)   -- PENDING / RUNNING
   AND b.status IN (0, 1)
   AND a.created_at < b.created_at;

CREATE UNIQUE INDEX IF NOT EXISTS conv_msg_cold_export_dedup_idx
    ON conv_msg_cold_export (conv_id, uid, direction, anchor_seq, max_msgs)
    WHERE status IN (0, 1);

COMMENT ON INDEX conv_msg_cold_export_dedup_idx IS
    '进行中任务按 (conv,uid,方向,锚点,条数) 唯一;完成/失败的任务允许重建';

COMMIT;
