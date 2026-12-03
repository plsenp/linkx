---
id: storage-schema
title: 存储 schema
type: reference
status: active
area: store, conv, read
owners: shen
updated: 2026-12-04
related: storage-partitioning, storage-archive, sequencer-invariants
---

# 存储 schema

> TL;DR:PG 里有 15 张业务表,按“每份状态只有一个写入方”划分:定序 4 张、
> 会话/封禁 3 张、outbox 1 张、热消息 1 张、冷数据 3 张、已读 1 张、资料 1 张、
> GC 游标 1 张。迁移按文件名升序执行,版本记在 `schema_migrations`。
> 适用:`migrations/0001`–`0017` ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

| 域 | 表 | 迁移 | 唯一写入方 | 主要读者 |
|---|---|---|---|---|
| 定序 | `seq_ckpt` | 0001 / 0002 | `sequencer/adapter/pgstore` | sequencer |
| 定序 | `conv_seq` | 0001 / 0010 | sequencer 快照事务 | sequencer;`read` 读 last_seq |
| 定序 | `seq_dedup_seg` | 0001 | sequencer 快照事务 | sequencer |
| 定序 | `seq_evt_dedup` | 0011 | sequencer 快照事务 | sequencer |
| 会话 | `conv` | 0003 | `conv.Store` | ingress、history、pusher |
| 会话 | `conv_member` | 0003 / 0015 | `conv.Store` | ingress、history、pusher、read |
| 会话 | `user_ban` | 0003 | `conv.Store` | ingress |
| outbox | `conv_outbox` | 0004 / 0012 / 0014 | `conv.Store` 插入;`conv.Relay` 改状态列 | relay |
| 消息 | `conv_msg` | 0006 / 0007 | `store` 消费者;`archive.Writer` 只删除已搬走的行 | history;archive 搬移 |
| 冷数据 | `conv_msg_cold_index` | 0008 | `archive.Writer` / GC | history、Exporter、GC |
| 冷数据 | `conv_msg_cold_floor` | 0008 | `archive.Writer` / GC | history、GC |
| 冷数据 | `conv_msg_cold_export` | 0008 / 0016 | `archive.Tasks` / Exporter / GC | history、下载端点 |
| 已读 | `conv_read` | 0009 | `read.Store` | read |
| 资料 | `user_profile` | 0013 | `profile.Service` | gateway、profile |
| GC | `archive_gc_cursor` | 0017 | `archive.Collector` | GC |

另有 `schema_migrations` 由 `scripts/migrate.sh` 维护,不属于业务表。
`0005` 编号不存在是有意的:群主唯一约束已并入 `0003`,不是漏文件。

## 细节与证据

### 定序四表

**`seq_ckpt`** 每个 raw 分区一行:`partition` 主键、`epoch`(每次 Claim +1)、
`raw_offset`(下一条待消费 offset,此前输出已被 kafka-seq 确认)、`raw_ts`
(该 offset 的时间包络)。必须按分区数预 seed;`0002` 硬编码
`generate_series(0, 63)`,共 64 行。未 seed 的分区 `Claim` 返回 “not seeded”。

**`conv_seq`**:`conv_id` 主键、`last_seq`、可空 `partition`。`partition` 是
分区归属围栏:`NULL` 表示迁移前旧行,首次被某分区写入时补上;其他分区再写
会被 `WHERE` 拦下,触发 `ErrConvSeqConflict`。会话活跃期删除行会导致 seq
回退,当前没有归档策略。

**`seq_dedup_seg`**:`(partition, end_offset)` 主键、`max_ts`、`entries bytea`。
条目为 32 字节定长大端编码:`key(16) | seq(8) | ts(8)`,约束
`length(entries) % 32 = 0`。`LoadDedupSegs` 按 `max_ts >= since` 过滤、
`end_offset` 升序;`Snapshot` 顺带删除 `max_ts < before` 的整段。

**`seq_evt_dedup`**:`key bytea` 主键(16 字节,`sha256(conv,sender,cmid)` 前
16 字节)、`seq`、`allocated_ts`。它只服务 `kind != ""` 的非用户记录,是全局
哈希表,没有分区列;按 `allocated_ts` 清理。重建分区映射时必须与
`seq_dedup_seg` 一起清空,否则重投会命中旧键、返回旧 seq 且不再 emit。

### 会话、成员与封禁

**`conv`**:`conv_id` 主键,`state` 1=正常 / 2=已解散,以及 `created_ts`、
`name`、`avatar`、`announcement`。单聊不建行,`conv_id` 由双方 uid 推导。
**没有 `owner_uid` 列**:群主只有 `conv_member.role = 2 AND state = 1`
这一份真相,由部分唯一索引保证每群最多一个在群群主。

**`conv_member`**:`(conv_id, uid)` 主键,`role` 0=成员 / 1=管理员 / 2=群主,
`state` 1=在群 / 2=已退群 / 3=被踢,`muted_until` 是毫秒截止时间(0=未禁言)。
状态行不删除,保留审计与重新入群判断。索引:`(uid) WHERE state=1` 查“我的群”;
`(conv_id) WHERE state=1` 供 `ListDialogs` 做成员计数 index-only scan;
`(conv_id) WHERE role=2 AND state=1` 保证单群主。

**`user_ban`**:`uid` 主键、`until_ts`(0=永久)、`reason`、`created_ts`。
判断统一放 SQL,避免各处重复写时间比较。

### outbox

**`conv_outbox`**:`id bigserial` 主键、`conv_id`、`kind smallint`、`payload`
(`ConvEvent` protobuf)、`created_ts`、`sent_ts`、`attempts`、`last_error`;
`0012` 加 `seq`,`0014` 加 `next_attempt_ts`、`dead_ts`。

这是唯一有两个写入方的表,但它们写的不是同一批列:`conv.Store` 插入行,
`conv.Relay` 只改 `sent_ts` / `seq` / `attempts` / `last_error` /
`next_attempt_ts` / `dead_ts`。事件内容写一次就不变,状态迁移单向,不算破例。

`cmid` 由 outbox id 派生(`evt-<id>`),重投拿到同一个 cmid。索引都是部分索引:
`(id) WHERE sent_ts=0` 扫待投递;`(sent_ts) WHERE sent_ts>0` 供 prune;
`(next_attempt_ts) WHERE sent_ts=0 AND dead_ts=0` 扫到期行;
`(dead_ts) WHERE dead_ts>0` 供死信清理。

### 热消息 `conv_msg`

`(conv_id, seq)` 主键,列:`seq`、`sender`、`kind`(空串=用户消息)、`body
bytea`、`ts`(sequencer 时间包络)、`raw_offset`、`stored_ts`(落库时间)。
`seq > 0`、`raw_offset >= 0`、`ts >= 0` 是检查约束。

主键就是幂等键:store 用 `ON CONFLICT (conv_id, seq) DO NOTHING`,重复消费
不需要额外去重表。`stored_ts - ts` 是消费延迟。`0007` 改为
`PARTITION BY HASH (conv_id)` 64 个分区(`conv_msg_p00`–`p63`),并加
`(ts, conv_id, seq)` 索引供归档找出“某月有数据的会话”。

`kind` 由服务端写,客户端不能自报;`sender` 在事件消息里是 actor。表里
**没有 `client_msg_id` 列**,`(conv_id, sender, cmid)` 对账索引尚未实现。

### 冷数据三表与 GC 游标

**`conv_msg_cold_index`**:`(conv_id, from_seq)` 主键,记录一个归档对象的
`to_seq`、`from_ts`、`to_ts`、`object_key`、`rows`、`bytes`、`created_at`;
约束 `from_seq <= to_seq`、`from_ts <= to_ts`、`rows > 0`。一行 = 一个
会话一个月;迟到旧行会产生同月的第二行。

**`conv_msg_cold_floor`**:`conv_id` 主键,`purged_before_seq`、
`purged_before_ts`、`updated_at`。它只回答“有过更早的、已按保留期删除”,
用来区分 `NONE` 与 `EXPIRED`。

**`conv_msg_cold_export`**:`task_id` 主键,`conv_id`、`uid`、`direction`
(1=BACKWARD / 2=FORWARD)、`anchor_seq`、`max_msgs`、`status`
(0=PENDING / 1=RUNNING / 2=READY / 3=FAILED)、`object_key`、`rows`、`bytes`、
`first_seq`、`last_seq`、`has_more_cold`、`token`、`token_expires_at`、
`object_expires_at`、`attempts`、`error`、`created_at`、`updated_at`。
`0016` 加部分唯一索引
`(conv_id, uid, direction, anchor_seq, max_msgs) WHERE status IN (0,1)`,
只对进行中的等价任务去重;完成/失败的任务允许重建。

**`archive_gc_cursor`**:单行(`name='dangling'`)的 `cursor_conv` /
`cursor_from` / `updated_at`,让悬空索引扫描可以分页续跑。

### 已读与资料

**`conv_read`**:`(conv_id, uid)` 主键,`last_seq` 是“已经读到第几条”
(`seq <= last_seq` 全部已读),`updated_ts` 只在位置前进时更新。它不占 seq、
不进 history、不进归档:已读是“当前指针”,每天会被改写,与消息的 5 年保留
生命周期完全不同。

**`user_profile`**:`uid` 主键,`name`、`avatar`、`updated_ms`。它是业务方
权威数据的只读投影,只缓存展示需要的字段;后写覆盖,`updated_ms` 由服务端填。
未知 uid 不返回,客户端用 `uid:1001` 兜底。

时间统一用 int64 毫秒。没有外键:uid 是外部系统概念,linkx 只存投影;
`user_profile` 是业务方权威数据的只读缓存,后写覆盖。

### 迁移执行

```bash
./scripts/migrate.sh "$PG_DSN"
```

runner 按文件名升序执行,已应用的版本写进 `schema_migrations`,重复执行跳过。
不要手写 `for f in migrations/*.sql`:`0007` 会 rename / 重建分区子表,不可重跑,
重跑报 `relation "conv_msg_p00" already exists`。`0007` 之后的文件漏掉不会在
启动时报错,只在运行时表现为插入失败或功能不可用。

## 怎么验证

```sql
-- 业务表数量应为 15(不含 schema_migrations)
SELECT count(*) FROM pg_tables
 WHERE schemaname='public' AND tablename NOT LIKE 'conv_msg_p%'
   AND tablename <> 'schema_migrations';

-- seed 与分区数都应为 64
SELECT count(*) FROM seq_ckpt;
SELECT count(*) FROM pg_inherits WHERE inhparent = 'conv_msg'::regclass;

-- 高水位、冻结情况
SELECT partition, epoch, raw_offset, raw_ts FROM seq_ckpt ORDER BY partition;
```

`psql \d+ conv_msg` 确认按 `HASH (conv_id)` 分区;`\d+ conv_outbox` 确认
`seq` / `next_attempt_ts` / `dead_ts` 及四个部分索引。pgstore 集成测试:

```bash
PG_TEST_DSN='postgres://...' go test ./internal/sequencer/adapter/pgstore/ -v
```

## 相关

- [conv_msg 分区](partitioning.md)
- [冷归档与导出](archive.md)
- [定序不变量](../sequencer/invariants.md)
