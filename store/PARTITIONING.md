# conv_msg 的分区与归档

> 状态：**设计 v2，未实施**。2026-11-17 决策：热 90 天、冷 5 年、归档器默认关、
> 冷数据进对象存储、冷读是独立流程（普通历史只读热表）。
> 涉及：`migrations/0007`、`store/`、新增 `archive/` 与 `cmd/archiver`、
> `history/`（新增冷读 RPC）、`gateway/`（新增帧命令）。

## 0. 结论

| 项 | 决定 |
|---|---|
| 热表 `conv_msg` | `PARTITION BY HASH (conv_id)`，64 分区 |
| 热窗口 | **滑动** 90 天 + 月对齐封存（实际热区 90–121 天，见第 3 节） |
| 冷存储 | **对象存储**（S3 兼容），每会话每月一个压缩对象 |
| 冷索引 | PG 两张小表：`conv_msg_cold_index`（活对象）+ `conv_msg_cold_floor`（已清理的水位） |
| 归档器 | 独立进程 / core 内嵌，`archive.enabled` **默认 false** |
| 保留 | 冷数据 5 年，到期删对象 + 删索引 + 写 floor |
| 普通历史 | **只查热表**，单表单语句；响应带 `older` 状态 |
| 冷读 | 独立 RPC `LoadCold` + 独立帧命令，不进普通翻页 |

## 1. 约束：代码里已经定死的事实

**F1 所有读都是「会话 + seq 范围」。** 三个查询（`LoadMsgRange` / `LoadMsgAfter` / `LoadMsg`）加 `MaxMsgSeq`，条件永远是 `conv_id = ? AND seq ? ?`。分区裁剪必须发生在 `conv_id` 上。

**F2 写的幂等靠 `ON CONFLICT (conv_id, seq)`。** unnest 批量插 500 行一条语句，重复消费必须仍然去重。**去重是表契约，分区方案不能削弱它。**

**F3 `ts` 是 raw 的 LogAppendTime（broker 墙钟 ms），同一会话内 seq 序 == ts 序。** 同一 conv 的消息进同一个 raw 分区，LogAppendTime 分区内单调；sequencer 按消费顺序分配 seq。

**F4 Kafka 保留 3 天，就是重放窗口。** **不变量：`hot_window` 必须远大于 Kafka 保留期。** 否则被归档的记录重放时会在热表重新插入一份，冷热两处重复。（90d vs 3d，安全。）

**F5 PG 的唯一约束必须包含全部分区键列。**

## 2. 热表按 `HASH (conv_id)`

| 方案 | 否决理由 |
|---|---|
| `RANGE (ts)` 一级 | ① F1 下不裁剪：翻页按 seq 不按 ts，每次扫全部月分区；② F5 下 PK 变 `(conv_id, seq, ts)`，`ON CONFLICT (conv_id, seq)` 不可用，去重被削弱 |
| `HASH + RANGE` 二级 | 同样死在 ②（分区键含 ts）。且 64×月数 个分区，DDL/vacuum 单元爆炸 |
| `LIST` 桶 + 应用传 bucket | PG 原生 HASH 已从 `conv_id` 直接裁剪，不需要应用多传一列 |

HASH 的正收益：裁剪到 1 个分区；PK 原样合法，同一会话全在一处分区，**唯一性是真全局唯一**。代价：模数不可原地改，64 是押注（撑到「90 天热数据 ≤ 5TB」，再大按 conv 分库）。

## 3. 窗口语义：滑动，不是 90 天整块切换

**这是对「第 91 天拉最近 7 天会跨表」这个疑问的回答。**

如果窗口是「90 天一块、到期整块归档」：第 91 天时第 1–90 天整体进了冷区，最近的 7 天（84–91）横跨两块——确实会跨。**这个实现方式是错的，不要用。**

实际语义是两条：

1. **滑动边界**：每次归档运行算 `cutoff = now - 90d`，只动 `ts < cutoff` 的行。边界每天前移，从不跳跃。
2. **月对齐封存**：归档粒度是「自然月」，只有**整个月都早于 cutoff** 才封存。今天是 11 月 17 日、cutoff 是 8 月 19 日，则 7 月及以前封存，8 月 1 日起全部留在热表——热区实际是 90–121 天。

所以在第 91 天拉最近 7 天，**必然全部在热表**：边界永远不早于 90 天前，而月对齐只会让边界更靠后。跨介质只发生在「往回翻超过 ~90 天」——那正是「走另一条流程」的场景，是显式的客户端动作，不是普通翻页的意外。

**归档进度落后不产生空洞。** 某行 `ts < cutoff` 但归档器还没搬到它，它就还在热表——热表是权威，冷索引是补充。任何时刻「这行在哪」由索引表是否存在对应对象决定，而索引行与热表删除在同一个 PG 事务里提交（第 6 节），不存在两边都没有的瞬间。

## 4. 冷存储：对象存储

**布局：**

```
<bucket>/<prefix>/<conv 前缀两位>/<conv_id>/<YYYY-MM>.<from_seq>-<to_seq>.jsonl.zst
例：linkx-cold/v1/7f/g:10086/2026-07.1024-8891.jsonl.zst
```

- **每会话每月一个对象**（迟到行会产生同月的第二个小对象，见第 6 节）。
- conv 前缀两位（哈希前两位）打散目录，避免单目录百万子目录。
- **为什么按会话而不是按时间混合**：冷读永远是「一个会话的一个 seq 段」，按会话组织意味着一次读取只打开需要的那一个对象；混合对象的每次冷读都要扫别人的数据。
- **格式 JSONL + zstd**：每行一个消息 JSON（`seq/sender/kind/body/ts`，body 是 base64）。zstd 由 franz-go 的传递依赖 `klauspost/compress` 提供，不新增模块；JSONL 可读、可直接用命令行排查。代价是比列存大 ~2 倍、解析 CPU 更高——冷读频率低，可以接受。将来要做分析型查询再换 parquet。
- **对象存储客户端**：定义窄接口 `BlobStore { Put, Get, Stat, Delete }`，第一实现用 `minio-go/v7`（S3 兼容，MinIO/OSS/COS 都可用）。这是项目第一个存储类外部依赖，记录在此。若目标云商的 S3 兼容不完整，只换实现、不动调用方。

## 5. PG 侧只加两张小表

```sql
-- 活着的冷对象目录。一行 = 一个对象。
CREATE TABLE conv_msg_cold_index (
    conv_id     text   NOT NULL,
    from_seq    bigint NOT NULL,     -- 对象内最小 seq
    to_seq      bigint NOT NULL,     -- 对象内最大 seq
    from_ts     bigint NOT NULL,
    to_ts       bigint NOT NULL,
    object_key  text   NOT NULL,
    rows        bigint NOT NULL,
    bytes       bigint NOT NULL,
    created_at  bigint NOT NULL,
    PRIMARY KEY (conv_id, from_seq)
);

-- 已清理数据的「水位」。一行 = 一个会话，回答 EXPIRED。
CREATE TABLE conv_msg_cold_floor (
    conv_id           text   PRIMARY KEY,
    purged_before_seq bigint NOT NULL,  -- seq ≤ 它的冷数据已被删
    purged_before_ts  bigint NOT NULL,
    updated_at        bigint NOT NULL
);
```

- 索引表尺寸：每 conv 每月 ~1 行。100 万活跃会话 × 60 个月 = 6000 万行 × ~120B ≈ 7GB，可以接受；更大量级时改成「每 conv 一行 + 月份→段 的 JSONB」，先不做。
- floor 每 conv 至多一行，有界。保留它只为一个目的：把「没有更早的了」和「有但已过 5 年删了」区分开（第 8 节）。

## 6. 归档协议：对象先写，PG 后提交

**顺序就是正确性。** 反过来的话（先删热表再写对象/索引），崩溃会留下「索引指不到的对象」或「哪儿都没有的行」。

单次运行（`cmd/archiver -once` 与常驻循环共用）：

1. 算 `cutoff = now - hot_window`；选出所有「整个月早于 cutoff」的封存月（通常 1 个，落后补跑时多个）。
2. 对每个封存月，对 64 个热分区：找出该月有数据的 `conv_id`（`(ts, conv_id)` 索引上做 index-only 扫描后去重）。
3. 对每个 (conv, 月)：读出该 conv 该月仍在热表的全部行（`conv_id` 主键前缀 + `ts` 过滤）→ 序列化 → `Put` 对象（key 由 `min(seq),max(seq)` 决定）→ `Stat` 校验 size 一致。
4. **单事务**：`INSERT` 索引行 + `DELETE` 对应的热表行。
5. 批间节流；单轮上限（如每分区 200 个 conv），跑不完下一轮继续。

**崩溃语义：**

| 崩溃点 | 结果 |
|---|---|
| Put 之前 | 无变化，下次重来 |
| Put 之后、事务提交前 | 留下孤儿对象；下次重跑按相同 key 覆盖写，幂等；事务提交后不再有孤儿 |
| 事务提交后 | 完成 |

孤儿对象由每月 GC 兜底：列 bucket 与索引表做差集，删除 7 天前的孤儿。

**迟到的旧行**（store 消费者长时间落后，`ts` 属于已封存月的行晚到）：下一次运行会再次扫到该封存月，这行构成同 (conv, 月) 的第二个对象（key 里的 seq 段不同），索引多一行。冷读按 seq 段归并，无影响。数量应极少，超过阈值告警。

## 7. 读路径：普通历史只碰热表，冷读是独立流程

### 7.1 普通 `List`（查询不变 + 一个状态字段）

查询还是单表单语句，`history.Service` 的 `Loader` 接口不变。变化的只有响应：

```proto
enum OlderState { OLDER_STATE_NONE = 0; OLDER_STATE_ARCHIVED = 1; OLDER_STATE_EXPIRED = 2; }
ListResponse { repeated Message msgs; bool has_more; OlderState older; bool gap_in_cold; }
```

`older` 只在「热表这页没取满」时判定（一次 `conv_msg_cold_index` 点查 + 一次 `floor` 点查）：

- 索引里有 `to_seq < 本页最小 seq`（BACKWARD）→ `ARCHIVED`
- 否则 floor 覆盖更早的 seq → `EXPIRED`
- 否则 `NONE`

**FORWARD 的一个例外要显式处理。** 客户端断线重连带着的 `after` 可能落在冷区（离线超过 90 天）。此时热表的 `seq > after` 从热区最小 seq 开始返回——中间隔着冷数据，直接返回就是造空洞。规则：`after < 热表该会话最小 seq` 且索引覆盖中间段时，`List(FORWARD)` 返回空页 + `older=ARCHIVED` + `gap_in_cold=true`，客户端先走冷读把缺口补到热区边界，再调普通 `List`。

### 7.2 冷读 `LoadCold`（新 RPC + 新帧）

```proto
rpc LoadCold(LoadColdRequest) returns (LoadColdResponse);
LoadColdRequest  { string conv; int64 uid; int64 anchor_seq; Direction direction; int32 limit; }
LoadColdResponse { repeated Message msgs; bool has_more_cold; }
```

网关侧新增 `CMD_HISTORY_COLD`(12) / `CMD_HISTORY_COLD_RESULT`(13)，`uid` 仍由网关从连接取。服务器侧流程：

1. 权限校验与普通 `List` 完全一致（`CanAccess`）。退群等于放弃会话，冷历史同样不给。
2. 查 `conv_msg_cold_index`：按方向取 seq 段与 anchor 相交的对象，**单次最多 3 个**。
3. `Get` 对象（并行）→ 解压 → 按 seq 过滤 → 排序 → 截 `limit`。
4. 冷页同样受 64KB 帧预算限制，截断方向跟翻页方向走（复用网关现有规则——那条规则是 e2e 抓出来的真 bug，冷路径不能再犯一次）。
5. 单独超时（15s）、单独限流。冷读不进普通翻页的延迟分布。

**为什么不做「普通历史自动跨介质」**（v1 曾想用一条 `UNION` 查热表和 PG 冷表）：

- 对象存储没有事务快照。热表的语句级快照保证在跨介质时不成立，要自己证明两段拼接不重不漏——v1 的设计推演过，FORWARD 方向存在真实的空洞窗口（归档提交落在两次查询之间）。
- 冷读延迟是热读的两个数量级，混进同一接口会把 p99 拖垮，且失败模式不同（对象 404 / 超时要重试/降级）。
- 分开后普通路径保持单表单语句，正确性是白送的；冷路径的幂等与状态由索引表与协议共同保证。

## 8. 保留 5 年与 EXPIRED

- 归档器每日运行；封存月到期满 5 年（按 `ts` 起算，即数据产生时间）后，purge 阶段：`Delete` 对象 → 删索引行 → `upsert` 一行 floor（`purged_before_seq = max(to_seq)`）。
- floor 让 `older` 能回答 `EXPIRED`：请求的 anchor 比所有活对象更早、但 floor 覆盖它 → 数据存在过、已清理。
- 5 年内不可恢复的删除（用户注销/会话解散）走另一条路径：`DELETE by conv_id`（热表裁剪到 1 个分区，冷对象按 conv 前缀直接删目录）。不在本篇范围。

## 9. 实施清单

1. `migrations/0007_msg_partition.sql`：热表分区化（rename → create + 64 分区 → copy → drop）+ `ts` 索引 + 两张冷索引表。无冷表。
2. `store/`：写入不变（自动路由）；`List`/`MaxSeq` 不变；新增 `OlderState` 判定查询（索引/floor 点查）。
3. `archive/` 包 + `cmd/archiver`（含 `-once`）+ core 装配（`archive.enabled` 默认 false）。
4. `history/`：`ListResponse` 加 `older`/`gap_in_cold`；新增 `LoadCold`。
5. `gateway/`：`HistoryResult` 加字段；新增两条帧命令；冷页截断复用现有规则。
6. 配置：`archive.{enabled, hot_window, retention, interval, batch}`、`object_store.{endpoint, bucket, access_key, secret_key, region, secure, prefix}`、`cold_read.{max_objects, timeout}`。
7. e2e：compose 加 MinIO；归档专项（见第 11 节）。

## 10. 待确认（实施前）

1. **对象存储目标是哪个**：MinIO（本地/自建）、OSS、COS 还是 S3？决定 `BlobStore` 的首个实现与 S3 兼容性风险。凭证放配置文件还是环境变量？
2. **冷读同步返回**是否可接受（单次最多 3 个对象、15s 超时）？还是想要异步导出式（提交任务 → 通知/轮询）——后者适合一次拉几个月的场景，代价是协议多一条状态机。
3. 冷数据的 **5 年从 `ts`（数据产生时间）起算**，确认？
4. 月对齐封存（热区 90–121 天浮动）确认？若要严格 90 天，就得放弃按月组织对象，回到「按归档批次组织」，冷对象数量会涨一个量级。

## 11. 验证计划（实施时）

- 归档器集成测试（`PG_TEST_DSN` + 本地 MinIO）：造数据 → 把部分行 `ts` 改成 120 天前 → 跑一轮 → 断言热表少、索引多、对象可读、总数不变。
- 崩溃幂等：Put 后杀进程（注入失败点）→ 重启 → 断言无重复对象、无丢失行。
- 读路径：普通 `List` 在归档前后翻页一致；`older` 三态各一个用例（NONE/ARCHIVED/EXPIRED）。
- 冷读：BACKWARD/FORWARD 翻页、跨月对象拼接、权限拒绝、`gap_in_cold` 补缺口链路。
- e2e：MinIO 进 compose；`hot_window` 调小 + 直接改 `ts` 制造封存月；断言 `CMD_HISTORY` 返回 `ARCHIVED`、`CMD_HISTORY_COLD` 取回、purge 后返回 `EXPIRED`。
- 反向验证：把归档的「对象先写、PG 后提交」顺序倒过来，幂等用例必须变红。
