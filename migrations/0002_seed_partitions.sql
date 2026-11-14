-- 按 raw topic 的分区数 seed seq_ckpt。
--
-- 必须与 raw / kafka-seq 的分区数完全一致(当前设计固定 64)。扩分区时重跑本
-- 文件即可:ON CONFLICT DO NOTHING 保证只补齐缺失的行,不动已有 epoch 与检查点。
--
-- 注意:如果 raw 的分区数减少,多出来的行不会自动删除 —— 缩分区需要人工处理,
-- 否则 Claim 可能拿不到预期的分区号。

INSERT INTO seq_ckpt (partition)
SELECT g FROM generate_series(0, 63) AS g
ON CONFLICT (partition) DO NOTHING;
