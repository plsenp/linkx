---
id: adr-0003-archive-v3
title: ADR 0003: 分区与冷归档 v3
type: adr
status: active
area: store, archive
owners: shen
updated: 2026-12-04
related: storage-partitioning, storage-archive
---

# ADR 0003: 分区与冷归档 v3

> TL;DR:热表按 `HASH (conv_id)` 64 分区,热窗口滑动 90 天并按自然月封存;
> 冷数据进 SeaweedFS、保留 5 年(从 `ts` 起算);普通历史只查热表,冷读走
> 异步导出。2026-11-17 两轮决策后定稿。
> 适用:`conv_msg` 分区与 `internal/archive` ｜ 负责人:shen ｜ 最后核对:2026-12-04

## Context

`conv_msg` 是消息历史的唯一权威,最初是普通表。随着历史增长,需要同时解决
三件事:单表体积、热数据查询延迟、超过热窗口的数据放哪。约束在代码里已经
定死:

- **F1 所有读都是“会话 + seq 范围”**:`LoadRange` / `LoadAfter` / `Load` 加
  `MaxSeq`,条件永远是 `conv_id = ? AND seq ? ?`。分区裁剪必须发生在
  `conv_id` 上。
- **F2 写入幂等靠 `ON CONFLICT (conv_id, seq)`**:store 批量插 500 行,
  重复消费必须去重。去重是表契约,分区方案不能削弱。
- **F3 `ts` 是 raw 的 `LogAppendTime`**:同一会话内 seq 序等于 ts 序。
- **F4 Kafka 保留 3 天就是重放窗口**:`hot_window` 必须远大于 Kafka 保留期,
  否则归档后的记录重放会在热表重新插入一份。
- **F5 PG 的唯一约束必须包含全部分区键列**:分区键只能是 `conv_id`。

设计目标:90 天内的历史保持单表单语句查询;更早的历史不拖慢普通翻页;
存储成本可控;冷读可被客户端显式触发;删除必须有明确保留期与可审计水位。

## Decision

1. **热表按 `HASH (conv_id)` 分 64 区**(`migrations/0007`)。同一会话所有行
   落在同一分区,主键 `(conv_id, seq)` 仍是全局唯一,`ON CONFLICT` 原样可用。
   64 是押注:目标是撑到“90 天热数据 ≤5TB”;模数不可原地改,再大按 conv
   分库。
2. **热窗口滑动 90 天 + 自然月对齐封存**。每次算 `cutoff = now - 90d`,
   只封存“整个月都早于 cutoff”的月份;实际热区 90–121 天。不是“90 天整块
   切换”,避免第 91 天拉最近 7 天时跨介质。
3. **冷数据进对象存储,目标 SeaweedFS**,SDK 用 `minio-go/v7`,凭证在配置
   文件(`object_store.access_key` / `secret_key`)。每会话每月一个
   `jsonl.zst` 对象,导出对象是 `jsonl.gz`。
4. **PG 只加三张小表**(`0008`):`conv_msg_cold_index`(活对象目录)、
   `conv_msg_cold_floor`(清理水位)、`conv_msg_cold_export`(导出任务)。
   `0016` 给进行中任务加部分唯一索引,`0017` 加 GC 游标。
5. **归档顺序:对象先写,PG 事务后提交**。单事务插入索引行 + 删除热行;
   崩溃只会留孤儿对象,下一次按相同 key 覆盖,幂等。
6. **冷数据保留 5 年,从 `ts` 起算**。到期 `Delete` 对象 → 删索引 →
   upsert floor;floor 用来区分“没有更早的”和“有过但已清理”。
7. **普通历史只查热表**,响应新增 `older`(`NONE` / `ARCHIVED` / `EXPIRED`)
   与 `gap_in_cold`;不自动跨介质拼接。
8. **冷读是异步导出**:`CreateExport` → worker 裁剪归档对象 → `READY` →
   独立 HTTP 端点下载。默认 500 条、上限 5000 条,单任务最多 8 个对象;
   令牌 1 小时,产物 24 小时。服务端代理下载,不用 presigned URL。
9. **归档器是独立进程 `cmd/archiver`**,`archive.enabled` 默认 false;
   GC 默认开启。core 不内嵌归档,避免入口服务承担重 IO。
10. **GC 删四类东西**:过期导出产物、过期任务行、孤儿对象、悬空索引。
    规则保守:key 形状不认识不动、太新的孤儿不动、`Stat` 不是“不存在”不动;
    删悬空索引必须在同一事务推进 floor。

## Consequences

正面:

- 普通历史保持单表单语句,只裁剪到一个分区;90 天内的延迟不受冷存储影响。
- 主键与去重契约不变;`(conv_id, seq)` 唯一性是真全局唯一。
- 冷读不阻塞普通翻页,导出产物落对象存储,网络断了可重新下载,不必重跑查询。
- 归档/GC/导出都有明确的崩溃语义;删除有 floor 可审计。

代价与边界:

- **64 分区不可在线改**;扩容要重建全表。按每会话每天 100 条估算,单分区
  约 2 亿行。
- 热区不是精确 90 天,而是 90–121 天;跨介质只发生在超过约 90 天的显式导出。
- 客户端要接受“历史可能异步到达”:`ARCHIVED` 不是“立刻给你”,而是“有,
  但要另走一趟”。协议多出三个 RPC、状态机与 404/410 区分。
- `conv_msg_cold_index` 每 conv 每月约一行;100 万活跃会话 × 60 个月约
  6000 万行、约 7GB。更大量级要改成“每 conv 一行 + 月份→段 JSONB”。
- 单任务最多 8 个对象 / 5000 条,更长的历史要多次建任务;不设“一个任务导完
  全部”,否则单任务耗时与失败成本随会话年龄线性增长。
- 导出完成目前只支持轮询,系统通知留 outbox 扩展位。
- GC 是全系统唯一有删除权限的地方,判错一次就是不可恢复的数据丢失;因此
  规则必须保守到“看不懂就放过”。

实现时与设计稿有三处差异,均已接受:网关只有一个 GET 帧(用 `refresh` bool
切换重签);`CreateExport` 不裁剪 anchor(按方向过滤,行为等价);冷区为空
时任务仍 `READY, rows=0`。详见
[conv_msg 分区](../reference/storage/partitioning.md)。

## Alternatives

**`RANGE (ts)` 一级分区。** 翻页按 seq 不按 ts,每次都要扫全部月分区;更致命
的是 PK 会变成 `(conv_id, seq, ts)`,`ON CONFLICT (conv_id, seq)` 失效,
重复消费无法靠主键去重。否决。

**`HASH + RANGE` 二级分区。** 同样死在“分区键含 ts”;64×月数 个分区,
DDL/vacuum 单元爆炸。否决。

**`LIST` 桶 + 应用传 bucket。** PG 原生 HASH 已能从 `conv_id` 直接裁剪,
不需要应用多传一列,也不需要自己维护桶映射。否决。

**同步 `LoadCold` 一次返回。** gRPC 默认 4MB 上限、15s 超时,一次最多三四
个对象、几百条;拉半年历史要翻几十次页,每次都在等对象 IO。异步导出把
“计算”和“交付”拆开,代价是协议多三态,收益是冷路径彻底不参与热路径的
延迟与容量模型。选择异步。

**presigned URL 直连对象存储。** 对象存储通常在内网,移动端够不着;而且
presigned URL 签出去后无法撤回,用户被踢出群了 URL 仍有效。选择服务端代理,
权限在下载那一刻重新校验。

**AWS SDK v2。** 会拖进 `smithy-go` 与一整套凭据链,默认去读 IMDS / 环境
变量;项目只需要 Put/Get/Stat/Delete/Presign,`minio-go` 依赖树干净。否决。

**以归档时间起算 5 年保留期。** 归档器停摆一周会悄悄给数据续命一周,用户
看到的“消息多老了”也会漂移。选择从 `ts` 起算。

**把归档器内嵌进 core。** 归档是重 IO 批处理,失败会拖累入口服务;独立进程
可以单独扩缩、单独重启,也能在 core 不部署时继续工作。选择独立进程,代价是
多一个必须记得启动的组件,因此用 `archive.enabled=false` 明确默认关闭。

## 验证

`e2e/ -archive` 25 条断言(形态 A/B 各跑一遍):建群发 10 条 → 改 `ts` →
`archiver -once` → 热表空 + `older=ARCHIVED` → 建导出 → 轮询 READY →
HTTP 下载解压比对 → 续拉到底 → 非成员 FORBIDDEN → 错误令牌 404 → purge 后
`older=EXPIRED` → 旧导出对象仍可下载 → 冷区空后新任务 `rows=0`。

集成测试覆盖归档只搬封存月、重复跑无副作用、`Put` 失败热表不动、导出
BACKWARD/FORWARD、`limit` 截断与 `has_more_cold`、权限拒绝、去重窗口、
任务归属、purge 写 floor。两条反向验证:先删热行后写对象会让 `Put` 失败
用例变红;去掉导出 `CanAccess` 会让退群用例变红。标准 52 条回归在分区表上
重跑通过。

## 相关

- [conv_msg 分区](../reference/storage/partitioning.md)
- [冷归档与导出](../reference/storage/archive.md)
- [存储 schema](../reference/storage/schema.md)
