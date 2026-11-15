-- 群主唯一性,以及删掉重复的所有者字段。
--
-- 1. conv.owner_uid 和 conv_member.role = 2(群主)是同一份信息的两份拷贝。
--    转让群主时必须同时改两处,漏一处就会有两个答案。而它从建表起就只被
--    写入、从未被读取 —— 删掉,让 role 成为唯一真相。
--    (如果要保留"创建者"这个概念,它是另一个字段,和可转让的群主不是一回事。)
--
-- 2. 「每个群最多一个在群群主」这条不变量之前只靠代码保证。TransferOwner
--    是「先降后升」两步,顺序写反就会短暂出现两个群主;中间失败则会一个
--    都没有。用部分唯一索引把它交给数据库守。
--
--    注意:约束在语句边界检查(非 deferred),所以转让必须先降后升,
--    顺序不能反。

BEGIN;

ALTER TABLE conv DROP CONSTRAINT IF EXISTS conv_owner_nonneg;
ALTER TABLE conv DROP COLUMN IF EXISTS owner_uid;

CREATE UNIQUE INDEX IF NOT EXISTS conv_member_single_owner_idx
    ON conv_member (conv_id) WHERE role = 2 AND state = 1;

COMMENT ON INDEX conv_member_single_owner_idx IS
    '每个会话最多一个在群群主。退群/被踢的行(state<>1)不参与,所以历史群主可以有多条';

COMMIT;
