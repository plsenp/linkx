-- ListDialogs 的成员计数索引。
--
-- 会话列表对每个会话执行一次 `count(*) FROM conv_member WHERE conv_id=? AND state=1`。
-- 现有索引都帮不上:
--   - PK (conv_id, uid) 不含 state,count 需要逐成员回表;
--   - conv_member_uid_idx 是 (uid) 部分索引,服务不了「按 conv 数人」;
--   - conv_member_single_owner_idx 的谓词是 role=2,每群最多一行。
-- 50 个万人群的列表就是约 50 万次回表。
--
-- 这个部分索引把 (conv_id) 与 state=1 放进索引,count(*) 可以走
-- index-only scan,不再回表。
BEGIN;

CREATE INDEX IF NOT EXISTS conv_member_active_count_idx
    ON conv_member (conv_id) WHERE state = 1;

COMMENT ON INDEX conv_member_active_count_idx IS
    'ListDialogs 的成员计数走 index-only scan;谓词 state=1 与查询一致';

COMMIT;
