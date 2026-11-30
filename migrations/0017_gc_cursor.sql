-- GC 悬空对象扫描游标。
--
-- sweepDangling 原来每轮都从 (conv_id, from_seq) 的第一行开始:进程重启
-- 或单轮超时后,下一次又从头扫,大索引表上永远扫不到后半段。游标落库后
-- 每页处理完就前进,一轮扫完清零,下一轮才从头开始。
CREATE TABLE IF NOT EXISTS archive_gc_cursor (
    name        text   PRIMARY KEY,
    cursor_conv text   NOT NULL DEFAULT '',
    cursor_from bigint NOT NULL DEFAULT 0,
    updated_at  bigint NOT NULL DEFAULT 0
);

COMMENT ON TABLE archive_gc_cursor IS
    'GC 悬空扫描的持久化游标;单行(name=''dangling''),扫完一轮清零';

COMMIT;
