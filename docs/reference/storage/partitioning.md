---
id: storage-partitioning
title: conv_msg 分区
type: reference
status: active
area: store, archive
owners: shen
updated: 2026-12-04
related: storage-schema, storage-archive, adr-0003-archive-v3
---

# conv_msg 分区

> TL;DR:热表 `conv_msg` 按 `HASH (conv_id)` 分 64 区;热窗口是滑动 90 天,
> 按自然月对齐封存,实际热区 90–121 天;普通历史只查热表,冷数据另走异步导出。
> 适用:`migrations/0006`–`0017` ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

| 项 | 决定 |
|---|---|
| 热表 | `PARTITION BY HASH (conv_id)`,64 个分区 |
| 热窗口 | **滑动** 90 天 + 月对齐封存(实际 90–121 天) |
| 冷存储 | 对象存储(S3 兼容),目标部署是 SeaweedFS;冷数据保留 5 年,从 `ts` 起算 |
| 普通历史 | 只查热表,单表单语句;响应带 `older` 状态 |
| 冷读 | **异步导出**:建任务 → worker 裁剪归档对象 → 客户端 HTTP 下载 |
| 归档器 | 独立进程 `cmd/archiver`,`archive.enabled` 默认 false |

## 细节与证据

### 五条已定死的事实

**F1 所有读都是“会话 + seq 范围”。** `LoadRange` / `LoadAfter` / `Load` 加
`MaxSeq`,条件永远是 `conv_id = ? AND seq ? ?`。因此分区裁剪必须发生在
`conv_id` 上,按时间分区对翻页没有帮助。

**F2 写入幂等靠 `ON CONFLICT (conv_id, seq)`。** store 用 unnest 批量插,
每片 500 行;重复消费必须仍然去重。去重是表契约,分区方案不能削弱它。

**F3 `ts` 是 raw 的 `LogAppendTime`。** 同一 conv 进同一个 raw 分区,
LogAppendTime 分区内单调,sequencer 按消费顺序分配 seq,所以同一会话内
seq 序等于 ts 序。

**F4 Kafka 保留 3 天就是重放窗口。** 不变量:`hot_window` 必须远大于 Kafka
保留期,否则被归档的记录重放时会在热表重新插入一份,冷热两处重复。
当前 90d vs 3d 是安全的。

**F5 PG 的唯一约束必须包含全部分区键列。** 因此分区键只能是 `conv_id`,
不能把 `ts` 加进主键。

### 为什么是 HASH (conv_id)

| 方案 | 否决理由 |
|---|---|
| `RANGE (ts)` 一级 | F1 下不裁剪,翻页按 seq 不按 ts,每次都扫全部月分区;PK 会变成 `(conv_id, seq, ts)`,`ON CONFLICT (conv_id, seq)` 失效,去重被削弱 |
| `HASH + RANGE` 二级 | 同样死在分区键含 `ts`;64×月数 个分区,DDL/vacuum 单元爆炸 |
| `LIST` 桶 + 应用传 bucket | PG 原生 HASH 已能从 `conv_id` 直接裁剪,不需要应用多传一列 |

HASH 的正收益:裁剪到 1 个分区;PK 原样合法,同一会话所有行在一处,
唯一性是真正的全局唯一。**代价是模数不可原地改**:64 是押注,目标是撑到
“90 天热数据 ≤5TB”。按每会话每天 100 条估算,单分区约 2 亿行;再大就按
conv 分库,不是继续加分区。

### 窗口语义:滑动 + 月对齐

不是“90 天一块、到期整块切换”。每次归档运行算 `cutoff = now - 90d`,只动
`ts < cutoff` 的行;边界每天前移,从不跳跃。归档粒度是自然月,只有**整个月
都早于 cutoff** 才封存。

例如今天是 11 月 17 日、cutoff 是 8 月 19 日:7 月及以前封存,8 月 1 日起
全部留在热表,实际热区是 90–121 天。第 91 天拉最近 7 天必然全部在热表:
边界永远不早于 90 天前,月对齐只会让边界更靠后。跨介质只发生在“往回翻超过
约 90 天”,那是显式的导出动作,不是普通翻页的意外。

**归档进度落后不产生空洞。** 某行 `ts < cutoff` 但归档器还没搬到它,它就还在
热表——热表是权威,冷索引是补充。索引行与热表删除在同一个 PG 事务提交,
不存在“两边都没有”的瞬间。

### 迁移与结构

| 迁移 | 内容 |
|---|---|
| `0007_msg_partition.sql` | rename 旧表 → 建 64 分区新表 → copy → drop 旧表;新增 `(ts, conv_id, seq)` 归档扫描索引 |
| `0008_cold.sql` | `conv_msg_cold_index` / `conv_msg_cold_floor` / `conv_msg_cold_export` |
| `0016_export_dedup.sql` | 清理重复任务,加“进行中任务”部分唯一索引 |
| `0017_gc_cursor.sql` | `archive_gc_cursor`,让悬空索引扫描可续跑 |

`0007` 不做原地改分区:它 rename 后重建,空库上是 no-op,存量库是一次全表
拷贝,生产要在维护窗口跑。它也不可重跑:分区子表名已存在会直接报错,迁移
runner 靠 `schema_migrations` 跳过。表结构细节见
[存储 schema](schema.md)。

### 读路径契约

普通 `List` 仍是单表单语句,新增的只有响应字段:

```proto
enum OlderState {
  OLDER_STATE_NONE = 0;
  OLDER_STATE_ARCHIVED = 1;
  OLDER_STATE_EXPIRED = 2;
}
ListResponse { repeated Message msgs; bool has_more; OlderState older; bool gap_in_cold; }
```

`older` 只在热表这页**没取满**(`has_more=false`)时判定,做一次
`conv_msg_cold_index` 点查 + 一次 floor 点查:

- 有活对象满足 `from_seq < anchor` → `ARCHIVED`;
- 否则 floor 覆盖更早的 seq → `EXPIRED`(“有过,已过 5 年清理”);
- 否则 `NONE`。

**FORWARD 的例外必须显式处理。** 客户端断线重连带的 `after` 可能落在冷区
(离线超过 90 天)。此时热表只从热区最小 seq 开始返回,中间隔着冷数据。
规则:锚点比本页第一条还早、且冷索引覆盖中间段时,返回空页 +
`older=ARCHIVED` + `gap_in_cold=true`;客户端先建导出任务把缺口补到热区
边界,再调普通 `List`。

`ARCHIVED` 的语义是“有,但要另走一趟”,不是“立刻给你”。这是异步导出
换来的协议代价,也换来了普通翻页的延迟不被对象存储污染。

### 冷读:异步导出

三个 RPC:`CreateExport` / `GetExport` / `RefreshExport`。网关侧有帧 12–15,
但只有一个 GET 帧,用 `refresh` bool 切换重签。大文件不走网关(帧上限
64KB),走独立 HTTP 端点 `GET /v1/cold/export/{task_id}`。

任务状态 `PENDING → RUNNING → READY / FAILED`;worker 单任务最多读 8 个
归档对象,默认 500 条、上限 5000 条;下载令牌 1 小时,导出对象 24 小时。
`404` 表示令牌过期或任务不存在(可 `RefreshExport`),`410` 表示产物已被
GC 删除(只能重建任务),`403` 表示已无成员权限。实现细节见
[冷归档与导出](archive.md)。

### 设计稿与实现的差异

| 设计稿 | 实际实现 |
|---|---|
| 网关侧 Create/Get/Refresh 各一对帧 | 只有一个 GET 帧,`ExportGetRequest.refresh` bool 切换重签 |
| `CreateExport` 把落在热区的 anchor 裁到冷区边界 | 不裁剪,按方向过滤(`seq < anchor` / `seq > anchor`);行为等价,真正的防御是 `List.older` |
| 冷区为空时导出任务失败 | 空结果仍 `READY, rows=0`,客户端据此判断“真的没有了” |

## 怎么验证

```bash
go test -race ./internal/archive/ ./internal/history/ ./internal/store/
```

`e2e/ -archive` 专项 25 条断言(形态 A/B 各跑一遍):建群发消息 → 改 `ts` →
`archiver -once` → 热表空 + `older=ARCHIVED` → 建导出 → 轮询 READY → HTTP
下载解压比对 → 续拉到底 → 非成员 FORBIDDEN → 错误令牌 404 → purge 后
`older=EXPIRED` → 旧导出对象仍可下载 → 冷区空后新任务 `rows=0`。

分区结构检查:

```sql
SELECT count(*) FROM pg_inherits WHERE inhparent = 'conv_msg'::regclass; -- 64
SELECT count(*) FROM seq_ckpt;                                          -- 64
```

归档只搬封存月、重复跑无副作用、`Put` 失败热表不动、导出 BACKWARD/FORWARD、
`limit` 截断与 `has_more_cold` 续拉、权限拒绝、去重窗口、purge 写 floor 都有
集成测试覆盖。两条反向验证:先删热行后写对象会让 `Put` 失败用例变红;
去掉导出 `CanAccess` 会让退群用例变红。

## 相关

- [存储 schema](schema.md)
- [冷归档与导出](archive.md)
- [ADR 0003:分区与冷归档 v3](../../adr/0003-archive-v3.md)
