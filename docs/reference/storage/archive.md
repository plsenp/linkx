---
id: storage-archive
title: 冷归档与导出
type: reference
status: active
area: archive
owners: shen
updated: 2026-12-04
related: storage-partitioning, storage-schema, adr-0003-archive-v3
---

# 冷归档与导出

> TL;DR:`cmd/archiver` 独立运行,先把 `conv_msg` 封存月搬进对象存储,再用
> 一个事务写索引、删热行。冷数据保留 5 年(从 `ts` 起算),冷读是异步导出:
> 建任务 → 裁剪对象 → HTTP 下载。`archive.enabled` 默认 false。
> 适用:`migrations/0008`–`0017` ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

| 项 | 实现 |
|---|---|
| 进程 | 只有 `cmd/archiver` 一种部署形态,core 不内嵌 |
| 开关 | `archive.enabled` 默认 **false**;不起 archiver 就没人归档 / GC / 导出 |
| 对象布局 | 每会话每月一个归档对象;每会话每次导出一个导出对象 |
| 正确性顺序 | **对象先写,PG 事务后提交**;反向会留下“哪儿都没有的行” |
| 保留 | 冷数据 5 年,从 `ts` 起算;到期删对象 + 索引 + 写 floor |
| 冷读 | 异步导出,客户端轮询;大文件走独立 HTTP,不走网关 |
| GC | 默认开启,清过期产物 / 任务行 / 孤儿对象 / 悬空索引 |

## 细节与证据

### 组件与配置

`cmd/archiver -mode=all|archive|export|gc`,`-once` 跑一轮。归档与导出跑在
同一个进程里但节奏不同:归档是每小时的后台批处理,导出是用户触发的按需任务,
GC 默认每 24 小时一次。

| 配置键 | 默认值 | 说明 |
|---|---|---|
| `archive.enabled` | false | 归档循环开关;显式 `-mode=archive` 但没开则报错 |
| `archive.hot_window` | 2160h(90 天) | 必须远大于 Kafka 3 天保留期 |
| `archive.retention` | 43800h(5 年) | 从消息 `ts` 起算,不是归档时间 |
| `archive.interval` | 1h | 归档循环间隔 |
| `archive.batch_convs` | 200 | 每个分区每页处理的会话数 |
| `archive.export_concurrency` | 4 | 同时运行的导出任务数 |
| `archive.token_ttl` | 1h | 下载令牌有效期 |
| `archive.object_ttl` | 24h | 导出产物有效期 |
| `archive.chunk_rows` | 5000 | 归档每次从热表读多少行 |
| `archive.max_object_bytes` | 1GiB | 单个归档对象上限,超了跳过并告警 |
| `archive.max_export_bytes` | 256MiB | 单次导出产物上限 |
| `gc.enabled` | true | GC 默认开启 |
| `gc.interval` | 24h | GC 循环间隔 |
| `gc.ready_row_ttl` | 7d | READY 任务行保留期 |
| `gc.failed_row_ttl` | 1d | FAILED 任务行保留期 |
| `gc.orphan_grace` | 7d | 太新的孤儿对象不动 |
| `gc.batch` | 200 | 每页处理量 |
| `object_store.endpoint/bucket/access_key/secret_key/region/secure/prefix` | — | 归档器与 API 服务必须读同一份 |

对象存储 SDK 是 `minio-go/v7`,只套一层 `BlobStore`
(`Put/Get/Stat/Delete`)。凭证走配置文件,不走环境变量;`Put` 显式带
`size`,避免流式 `-1` 触发 multipart。

### 对象布局与格式

```
<prefix>/<shard>/<conv_id>/<YYYY-MM>.<from_seq>-<to_seq>.jsonl.zst   归档对象
<prefix>/export/<shard>/<conv_id>/<task_id>.jsonl.gz                导出对象
例:v1/7f/g:10086/2026-07.1024-8891.jsonl.zst
```

`shard` 是 `conv_id` 的 FNV 前两位十六进制,用来打散目录;`safePath` 把
`/` 换成 `_` 只是防御,正常 conv_id 不含斜杠。月份用 UTC 自然月,避免服务器
时区变化让同一个月出现两个对象。

**每会话每月一个对象**是刻意的:冷读永远是“一个会话的一个 seq 段”,按会话
组织意味着一次导出只打开需要的对象。迟到旧行会产生同月的第二个小对象,
key 里的 seq 段不同,索引多一行,冷读按 seq 段归并,无影响。

归档格式 JSONL + zstd(每行 `seq/sender/kind/body/ts`,body 是 base64);
导出格式 JSONL + gzip。内部存储优化压缩率,对外交付优化可解码性:gzip 在
移动端、浏览器、标准库里都是白送的。

### 归档协议

单次运行:

1. 算 `cutoff = now - hot_window`;只选“整个月早于 cutoff”的封存月,从最老
   的可封存月开始,单轮最多 3 个月(停摆后先补老月份,不会永远卡在最新 3 个)。
2. 对每个封存月遍历 64 个热分区,用 `(ts, conv_id, seq)` 索引找出该月有数据
   的 conv,按 `batch_convs=200` keyset 分页,直到该分区该月没有更多会话。
3. 对每个 `(conv, 月)` 流式读热行(`chunk_rows=5000`)→ 写临时文件 →
   zstd → `Put` → `Stat` 校验 size。
4. **单事务**:`INSERT` 一条 `conv_msg_cold_index` + `DELETE` 对应热表行。
   读与删之间行数变化会返回 `errChanged`,本轮放弃该会话。

崩溃语义:

| 崩溃点 | 结果 |
|---|---|
| Put 之前 | 无变化,下次重来 |
| Put 之后、事务提交前 | 孤儿对象;下次按相同 key 覆盖写,幂等 |
| 事务提交后 | 完成 |

超过 `max_object_bytes` 的 conv-month 跳过并告警,不拖垮整轮;`conv_msg_cold_index`
的 `rows` 必须 >0,所以空结果不会写索引。

### GC:四类清理与三条护栏

`cmd/archiver -mode=gc` 每轮删四类:

| 删什么 | 判据 |
|---|---|
| 过期导出产物 | `object_expires_at` 到期 |
| 过期导出任务行 | READY 7 天 / FAILED 1 天 |
| 孤儿对象 | 在 bucket 里但没有任何索引/任务行引用 |
| 悬空索引 | 索引行在、对象已不存在 |

前两类回收空间;第四类改的是读路径会看到的状态:索引行留着会让 `older`
一直答 `ARCHIVED`,客户端建一个必然失败的导出任务。所以删悬空索引时必须
**同一个事务把 floor 推到该行的 `to_seq`**,只删行会让 `older` 退回 `NONE`,
谎报“到底了”。

GC 是全系统唯一有删除权限的地方,规则必须保守:

- **key 形状不认识就不动**;同一个 bucket 可能有别的系统写的东西。
- **太新的孤儿不动**(默认 7 天):`Put` 完成但事务未提交的几秒里,对象看起来
  就是孤儿。
- **`Stat` 报的不是“不存在”就不动**:存储抖动、权限、超时会伪造“对象没了”,
  据此删索引就是不可恢复的数据丢失。

`archive_gc_cursor` 保存悬空扫描游标,每页推进,扫完一轮清零,避免进程重启后
永远从头扫。

### 保留 5 年与 purge

`Writer.RunOnce` 先归档再 purge:封存月内所有行 `ts < now - 5y` 后,
`Delete` 对象 → 删索引 → `upsert` floor(`purged_before_seq = max(to_seq)`)。
用 `ts` 而不是归档时间:用户看到的是“消息多老了”,归档器停摆一周不能悄悄
给数据续命一周。floor 只回答“有过、已清理”,不保留内容。

5 年内不可恢复的删除(用户注销 / 会话解散)走另一条路径:
`DELETE by conv_id`(热表裁剪到 1 个分区,冷对象按 conv 前缀删目录),
不在本流程内。

### 冷读:异步导出

任务表 `conv_msg_cold_export` 是临时状态,不是账本。`CreateExport` 先查最近
10 分钟内同 `(conv, uid, direction, anchor_seq, max_msgs)` 且非 FAILED 的任务,
命中直接返回;`0016` 的部分唯一索引把并发创建收敛到数据库层。单用户进行中
任务上限 20。

worker 流程:

1. `UPDATE ... WHERE status=0 OR (status=1 AND updated_at < now-5min)
   ORDER BY created_at LIMIT n FOR UPDATE SKIP LOCKED RETURNING *`;
   全局并发默认 4,`attempts++`。
2. 权限复核 `CanAccess(conv, uid)`;建任务到执行之间用户可能已退群。
3. 查 `conv_msg_cold_index` 取相交对象:BACKWARD 按 `to_seq DESC`、FORWARD
   按 `from_seq ASC`,单任务最多 8 个对象。
4. 逐个 `Get` → 解压 → 解析 → 按 seq 与方向过滤 → 累积到 `limit`;
   同一会话的对象之间 seq 不重叠,不需要去重拼接。
5. 排序(一律 seq 升序)→ 序列化 → gzip → `Put` → `Stat`。
6. 一个事务更新任务行:`status=READY`、rows/bytes、first/last seq、
   `has_more_cold`、object_key、token、`token_expires_at=now+1h`、
   `object_expires_at=now+24h`。

失败重试:`attempts < 3` 退回 PENDING,按 `attempts × 30s` 退避;否则
FAILED + error。RUNNING 超过 5 分钟没更新视为 worker 崩溃,可被重新抢;
长任务靠心跳续租(`leaseTTL/3`,约 100 秒)。

下载端点 `cold_http.addr` **没有默认值**,不配置就不启动,示例用 `:9095`。
`GET /v1/cold/export/{task_id}` 带 Bearer token:

| 状态 | 含义 | 客户端动作 |
|---|---|---|
| 200 `application/gzip` | 流式下载 | 解压 JSONL |
| 404 | 令牌无效/过期,或任务不存在 | 调 `RefreshExport` 重签 |
| 410 | 产物已被 GC 删掉 | 重建任务(重签没用) |
| 403 | 权限已失效(退群) | 提示无权限 |

token 只回答“这张票属于这个任务”,不回答“你是谁”;下载时仍按任务行 uid 做
`CanAccess`。服务端代理而不是 presigned URL:对象存储通常在内网、移动端够不着,
且权限必须在下载时重新校验,presigned URL 签出后无法撤回。

### 设计稿与实现的差异

| 设计稿 | 实际实现 |
|---|---|
| 网关侧 Create/Get/Refresh 各一对帧 | 只有一对 GET 帧,`ExportGetRequest.refresh` bool 切换重签 |
| `CreateExport` 把热区 anchor 裁到冷区边界 | 不裁剪,按方向过滤;锚点落热区时自然取全部冷数据,行为等价 |
| 冷区为空时任务失败 | 空结果仍 `READY, rows=0`,客户端按 rows 判断“真的没有了” |
| GC 只做过期对象 | 已补齐四类清理,含悬空索引推 floor |

### 运维注意

归档器默认关闭,上线后先确认 `cmd/archiver` 真的在跑,否则热表会一直涨。它主要
靠日志与 `archive.Stats` / `GCStats`(`Months`、`Convs`、`Rows`、`PurgedObjects`、
`Skipped`、`OrphanObjects`、`DanglingIndex`)观测,没有专门的 Prometheus 指标。
归档失败会中断本轮并返回错误:先查对象存储连通性、bucket 与临时盘,再查 PG。

## 怎么验证

```bash
go test -race ./internal/archive/
```

集成测试(需 `PG_TEST_DSN` + 真实 SeaweedFS)覆盖:只搬封存月、重复跑无副作用、
`Put` 失败热表不动、导出 BACKWARD/FORWARD、`limit` 截断与 `has_more_cold` 续拉、
权限拒绝、去重窗口、任务归属、purge 写 floor。`e2e/ -archive` 25 条断言覆盖
建任务 → READY → HTTP 下载 → 续拉 → 404/410/403 → purge 后 `EXPIRED`。

两条反向验证必须保持:把归档改成“先删热行后写对象”,`Put` 失败用例变红
(热行已删,数据丢了);去掉导出的 `CanAccess`,退群用例变红(下载成功)。

## 相关

- [conv_msg 分区](partitioning.md)
- [存储 schema](schema.md)
- [ADR 0003:分区与冷归档 v3](../../adr/0003-archive-v3.md)
