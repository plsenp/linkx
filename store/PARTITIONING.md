# conv_msg 的分区与归档

> 状态：**设计，未实施**。实施前需要先拍板第 8 节的几个问题。
> 涉及：`migrations/0007`、`store/`、新增 `archive/` 与 `cmd/archiver`、`history/`（零改动）。

## 0. 结论

| 项 | 决定 |
|---|---|
| 热表 `conv_msg` | `PARTITION BY HASH (conv_id)`，64 个分区 |
| 冷表 `conv_msg_cold` | `PARTITION BY RANGE (ts)`，按月分区 |
| 归档器 | 独立进程 / core 内嵌（`archive.enabled`，**默认关**） |
| 搬迁粒度 | 单批 5000 行，`DELETE ... RETURNING` 与 `INSERT` 同事务 |
| 读路径 | 路由放在 `store.Store` 内部；`history.Service` 的 `Loader` 接口不变 |
| 归档水位 | 默认 90 天（`hot_window`），必须远大于 Kafka 保留期 |

## 1. 约束：代码里已经定死的事实

**F1 所有读都是「会话 + seq 范围」。** 三个查询（`LoadMsgRange` / `LoadMsgAfter` / `LoadMsg`）加 `MaxMsgSeq`，条件永远是 `conv_id = ? AND seq ? ?`，没有跨会话、没有按时间查。这是分区键选择的第一依据：分区裁剪必须发生在 `conv_id` 上。

**F2 写的幂等靠 `ON CONFLICT (conv_id, seq)`。** store 用 unnest 批量插 500 行一条语句，重复消费同一条记录必须仍然去重。**去重语义是表契约的一部分，分区方案不能削弱它。**

**F3 `ts` 是 raw 的 LogAppendTime（broker 墙钟 ms），同一会话内 seq 序 == ts 序。** 依据：同一 conv 的消息进同一个 raw 分区（key = conv_id），LogAppendTime 在分区内单调；sequencer 按消费顺序分配 seq。这条性质是冷热两段能简单拼接的前提。

**F4 Kafka 保留 3 天，就是重放窗口。** 3 天之前的记录不可能再被投递一次，因此「从热表移走」不破坏去重。**不变量：`hot_window` 必须远大于 Kafka 保留期**（90d vs 3d）。反过来——如果 hot_window 短于保留期，被归档的记录重放时会在热表里重新插入一份，冷热两处重复。

**F5 PostgreSQL 的硬约束：唯一约束必须包含全部分区键列。** 这一条直接决定了下面一半的取舍。

## 2. 决策一：热表按 `HASH (conv_id)`

**为什么不是按时间分区：**

| 方案 | 否决理由 |
|---|---|
| `RANGE (ts)` 一级 | ① F1 下查询不裁剪：翻页按 seq 不按 ts，每次扫全部月分区；② F5 下 PK 必须变成 `(conv_id, seq, ts)`，`ON CONFLICT (conv_id, seq)` 直接不可用（PG 报 "no unique constraint matching"），幂等被削弱成三列去重 |
| `HASH (conv_id)` + `RANGE (ts)` 二级 | 同样死在 ②：分区键含 ts，PK 仍要带 ts。另外 64 桶 × 12 月 = 768 个分区，DDL 与 vacuum 单元爆炸，换来的「按月 DROP」用冷热两表就能做到，且冷表不用背 64 倍分区 |
| `LIST` 分桶 + 应用传 `bucket` 列 | PG 原生 `HASH (conv_id)` 已经从 `conv_id` 直接裁剪，不需要应用多算一个桶、多传一列 |
| 不分区，定期 `DELETE` | 没有可 `DROP` 的单元；整表膨胀、vacuum 粒度是整表；索引回收慢。分区至少把维护单位切成 64 份 |

**HASH 方案的正收益：**

- F1：`conv_id = ?` 恒定裁剪到 **1 个分区**，主键范围扫描，与单表等价。
- F5：`conv_id` 就是分区键，`PRIMARY KEY (conv_id, seq)` 合法，`ON CONFLICT (conv_id, seq)` 原样可用。同一个会话的全部行必然落在同一个分区里，唯一性就是全局唯一性——不是「近似」。
- 维护单位从 1 张巨表变成 64 份：归档按分区循环，每批的锁与 WAL 只碰一个分区。

**代价（诚实记录）：**

- 模数**一经建表不可原地改**。64 是押注：单 PG 撑到「90 天热数据 ≤ 5TB」为止；再大一个数量级，答案是按 conv 分库，而不是在单库里加分区。选 64 而不是 128/256 的理由见第 6 节。
- 哈希分区无法 `DROP` 单个时间段——这正是冷表存在的理由。

## 3. 决策二：归档 = 冷热两表，同库

**为什么不是「热表内直接 DELETE 旧行」：** 能删，但没有 DROP 单元，删几亿行意味着持续的 WAL 与 vacuum 压力，索引膨胀只能靠 REINDEX 回收。冷表按月分区后，长期保留期满时 `DROP PARTITION` 是 O(1)。

**为什么冷表必须同库：** 搬迁是「DELETE 热 + INSERT 冷」，同库同事务保证**原子**——提交瞬间，一行要么在热、要么在冷，读路径不存在两处都看不到的窗口。跨库/冷存储就退化成两阶段（先写冷 → 确认 → 再删热），读路径要容忍短暂重复并做去重。这个代价不值得在现阶段付。

**冷表结构：**

- `PARTITION BY RANGE (ts)`，月分区（`conv_msg_cold_2026_11`）。
- 主键 `(conv_id, seq, ts)`：`ts` 在键里是 F5 的要求；`(conv_id, seq)` 前缀服务唯一的查询形态。冷表不需要去重（重放窗口只有 3 天，冷数据早超出），PK 只用于索引。
- **列裁剪**：去掉 `raw_offset`（raw 3 天就删了，冷表里留着是 8B/行的死重），加 `archived_ts`（归档时间，排查「这行什么时候搬的」用）。`stored_ts` 保留。
- 冷表可以放独立的 tablespace（便宜盘），但不分库。先不做，留作成本优化项。

## 4. 读路径：一条 SQL 查两张表，`history` 零改动

路由放在 `store.Store` 内部（它已经是 `history.Loader` 的实现），`history.Service` 一行不改。

**先说结论：读路径用单条 `UNION ALL`，不要拆成「先查热、再查冷」两条语句。** 拆开有一个真实的空洞窗口：

> FORWARD 补缺口，`after` 落在冷区。第一条查冷表拿到 `41..50`（冷表就这么多）；归档事务恰好在两条查询之间提交，把 `51..55` 从热搬到冷；第二条查热表从 `50` 往后拿，拿到的是 `56..70`。`51..55` 两边都没被查到——客户端拿到 `41..50, 56..70`，这个洞除非它重新从头拉，否则永远不会补上。
>
> BACKWARD 方向靠「冷锚点 = 热页最小 seq」可以证明没有这个问题，但两个方向用两套证明、两套边界，正确性靠推理而不是靠机制——不值得。

单条语句靠**语句级快照**把这个问题从根上消掉：一条语句开始的那一刻，一行要么在热、要么在冷（搬迁是单事务原子的），`UNION ALL` 的结果按定义完整且不重复。

```sql
-- BACKWARD
SELECT * FROM (
    (SELECT conv_id, seq, sender, kind, body, ts, raw_offset
       FROM conv_msg      WHERE conv_id = $1 AND seq < $2 ORDER BY seq DESC LIMIT $3)
    UNION ALL
    (SELECT conv_id, seq, sender, kind, body, ts, 0::bigint
       FROM conv_msg_cold WHERE conv_id = $1 AND seq < $2 ORDER BY seq DESC LIMIT $3)
) u ORDER BY seq DESC LIMIT $3;
```

- **每个分支各自 `ORDER BY ... LIMIT`**：分支走自己的 `(conv_id, seq)` 索引，只取 n 行；外层只对最多 2n 行排序。不会因为某个会话历史很长而退化成全量排序。
- 热表那个分支被哈希裁剪到 **1 个分区**；冷表分支对每个月分区各取 n 行做 MergeAppend。
- FORWARD 同构（`seq > $2 ORDER BY seq ASC`）；`LoadMsg`（单条）是 `seq = $1`，`UNION ALL LIMIT 1`。
- **`MaxSeq`** = 两侧 `MAX(seq)` 取大（同样一条语句）。会话被整体归档后热表为空，历史仍然拉得到。

**代价**：冷表分支在「`after` 落在热区」的常见情况下是空扫——每月分区一次索引探测后返回 0 行，24 个分区也就几十微秒。这是为正确性付的固定成本，比维护一张 `conv_archive_watermark` 水位表便宜得多（那是第二份状态、第二个写入方）。

> 设计过程中先在文档里写了「先查热、再查冷 + 锚点」的两段式，推演 FORWARD 的归档并发时发现了上面那个洞，改为单语句。记录在此：这个问题值得在实施时用第 9 节的并发用例钉住。

## 5. 归档器

新增包 `archive/`，装配与 store 消费者同构：形态 B 走 `cmd/archiver`，形态 A 走 core 内嵌。**`archive.enabled` 默认 false**——和 `store.enabled` 的取向相反，理由：不归档只是热表变大，不会丢数据；而误开一次会把不该搬的数据搬走。数据搬移方向的开关应该显式打开。

单批：

```sql
WITH batch AS (
    SELECT ctid FROM conv_msg_pN
    WHERE ts < $1
    ORDER BY ts
    LIMIT $2
    FOR UPDATE SKIP LOCKED
), moved AS (
    DELETE FROM conv_msg_pN c USING batch b
    WHERE c.ctid = b.ctid
    RETURNING c.conv_id, c.seq, c.sender, c.kind, c.body, c.ts, c.stored_ts
)
INSERT INTO conv_msg_cold (conv_id, seq, sender, kind, body, ts, stored_ts, archived_ts)
SELECT *, $3 FROM moved
```

- **单批单事务**：搬与删原子。崩溃在任何时刻重启，已提交的批不会重复、未提交的回滚——**不需要水位表**，冷表里有行就是搬过。
- **`SKIP LOCKED`**：多个归档器实例并存也安全（虽然部署上只需要一个）。
- **按分区循环**：外层 foreach 64 个热分区，内层循环批次直到无可搬或达到单轮上限（如 5000 行 × 200 批），跑不完下一轮继续。单分区粒度的锁与 WAL，避免长事务。
- **`ORDER BY ts`**：走 ts 索引，锁范围局部化。
- **监控**：每分区 `SELECT min(ts)`（ts 索引下 O(1)）即归档水位；计数 moved 行数 / 秒、失败次数。
- **节流**：批间 sleep（如 50ms），不让归档抢消费者的 IO。

热表需要 `ts` 上的索引（每个分区各一个）。它是归档器唯一的索引消费者，写放大估计 5% 左右。没有它，`ts < cutoff` 的每批都是全分区扫描。

## 6. 容量与参数

单行 ≈ body + 60B 头部 + 主键与 ts 索引 ≈ body + 120B。按 body 平均 200B 估：**320B/行**。

| 日增消息 | 90 天热数据 | 单分区（64） |
|---|---|---|
| 1000 万 | ~290 GB | ~4.5 GB |
| 1 亿 | ~2.9 TB | ~45 GB |
| 10 亿 | ~29 TB | ~450 GB |

第二行（1 亿/天）单分区 ~45GB，已经接近「单分区 vacuum 与索引仍舒服」的上限；第三行说明 10 亿/天不是单库的事——那时的答案是按 conv 分库 + 缩短 hot_window，不是更多的分区。64 的选择是「单 PG 的合理上限内，分区数不成为负担」——PG 17 对哈希裁剪是常数开销，64 与 256 的查询计划成本差别很小，但 256 个分区的 DDL/vacuum 单元是 4 倍。与 kafka-seq 的 64 分区保持一致，运维心智只有一套数字。

## 7. 迁移（0007）

单个事务内完成，PG 的 DDL 是事务性的：

```sql
ALTER TABLE conv_msg RENAME TO conv_msg_legacy;
CREATE TABLE conv_msg (...) PARTITION BY HASH (conv_id);
DO $$ BEGIN FOR i IN 0..63 LOOP
    EXECUTE format('CREATE TABLE conv_msg_p%s PARTITION OF conv_msg
                    FOR VALUES WITH (MODULUS 64, REMAINDER %s)', i, i);
END LOOP; END $$;
CREATE INDEX ON conv_msg (ts);          -- 自动落到每个分区
INSERT INTO conv_msg SELECT * FROM conv_msg_legacy;
DROP TABLE conv_msg_legacy;
-- 冷表 + 预建月分区（cutoff 月 与 下月）
```

现在库里只有 e2e 数据，这条迁移秒级完成。**如果上生产前已经有大量数据**，锁表 COPY 不可接受，那时的做法是在线迁移：建新表 → 触发器/双写同步增量 → 分批回填 → 短暂切换。这条路径写在文档里备查，现在不做。

`store` 侧的写入语句不用改：unnest 批量插入对分区表自动路由（一批 500 行最多路由到 64 个分区，可接受）。读语句加冷表变体（sqlc 照常生成），`store.Store` 里换成第 4 节的 UNION 查询。

## 8. 待拍板

1. **`hot_window` 默认 90 天？** 它决定热表大小与 vacuum 成本，不决定可用性（冷表仍在线可查，只是多一跳）。
2. **冷数据保留多久？** 永久保留（永不 DROP）还是 N 年后 DROP 分区？这是产品/合规问题，机制上两者都支持。
3. **`archive.enabled` 默认 false** 是否同意？理由见第 5 节。
4. **冷表先不分离到独立库/存储**、只考虑 tablespace，是否同意？同库是原子搬移的前提。
5. 历史查询要不要暴露「更早的已被归档」的信号？现在客户端看到的是 `has_more=false` 到底——如果冷数据将来真的被 DROP，客户端翻到头就是真到头；产品上是否要区分「没有更多」和「已过期」，需要客户端协议加字段（`CMD_HISTORY_RESULT` 加一个 flag）。

## 9. 验证计划（实施时）

- 归档器集成测试（`PG_TEST_DSN`，与 conv 集成测试同款）：造 3 个会话 × 各自消息 → 归档 cutoff 之前的 → 断言热表少、冷表多、总数不变、`MaxSeq` 正确。
- 读路径：归档前后 `LoadRange` / `LoadAfter` 翻页结果一致；**并发用例**——读一页、提交一批归档、再读下一页（两个方向都做），断言无重复无缺口。单语句设计下这是快照保证的，用例的作用是把它钉住，防止将来有人把查询拆回两条语句。
- e2e：`hot_window` 设成 0 跑一轮归档，断言 `CMD_HISTORY` FORWARD 仍 `1..N` 连续、新消息继续进热表。
- 归档器崩溃幂等：搬一批、杀掉、重启，断言冷热总数不变。
- 反向验证：把归档事务里的 DELETE 与 INSERT 拆成两个事务，并发用例必须变红——否则说明用例根本没覆盖到并发窗口。
