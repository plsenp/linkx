---
id: sdk-local-store
title: SDK 本地消息库
type: reference
status: active
area: sdk, storage
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: sdk-overview, sdk-protocol
---

# SDK 本地消息库

> TL;DR:native SDK 用**单文件 SQLite** 保存消息、游标、墓碑、待发送;全保留、
> 默认不淘汰、一期不加密,必须排除系统备份。查询走 Request 26/27/28。
> 适用:客户端接入方 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- **单文件,不是 `sync.db` + `messages.db`**:收到消息与推进游标经常要在同一事务
  语义里完成,拆两个文件会留下「消息在、游标没动」的崩溃裂缝。
- 路径为 `<APP 沙箱>/linkx/<uid>/*.db`,由 C ABI 的 `store.path` 配置;不配
  `store.path` 的 `linkx_client_new` 三参数版不落库。
- `PRAGMA journal_mode=WAL; synchronous=NORMAL`:崩溃最多回滚最后一个事务,
  消息重拉、游标重放,符合 at-least-once。
- **全保留**:清理只能由客户端显式调用;`ClearLocal` 只删 `msg`,
  游标/待发送/墓碑不清理。
- **一期不加密**,依赖 OS 沙箱;**默认排除系统备份**(iOS
  `NSURLIsExcludedFromBackupKey`,Android `noBackupFilesDir`)。重装/换机不保留
  本地历史,这是"设备本地缓存"语义。
- **`StoreResult` 回执未实现**:driver 对落盘错误直接忽略,没有
  `Event::LocalStoreError`。

## 细节与证据

### schema(实际 v1)

```sql
CREATE TABLE msg (                -- 已确认记录
  conv    TEXT NOT NULL,
  seq     INTEGER NOT NULL,
  ts      INTEGER NOT NULL,
  sender  INTEGER NOT NULL,
  kind    TEXT NOT NULL DEFAULT '',
  cmid    TEXT NOT NULL DEFAULT '',
  body    BLOB NOT NULL,          -- 原始 Content/ConvEvent/Revoke 字节(透传)
  PRIMARY KEY (conv, seq)
);
CREATE INDEX msg_conv_ts ON msg(conv, ts);
CREATE INDEX msg_ts      ON msg(ts);
CREATE INDEX msg_sender  ON msg(sender, ts);
CREATE INDEX msg_cmid    ON msg(cmid) WHERE cmid <> '';

CREATE TABLE conv_state (
  conv     TEXT PRIMARY KEY,
  last_seq INTEGER NOT NULL,      -- 已连续交付到的位置(只前进)
  max_seq  INTEGER NOT NULL,
  read_seq INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE tombstone (          -- 撤回目标
  conv       TEXT NOT NULL,
  target_seq INTEGER NOT NULL,
  revoke_seq INTEGER NOT NULL,
  PRIMARY KEY (conv, target_seq)
);
CREATE TABLE pending (            -- 未确认发送
  cmid     TEXT PRIMARY KEY,
  conv     TEXT NOT NULL,
  body     BLOB NOT NULL,
  created  INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0
);
```

schema 版本存在 `PRAGMA user_version`(当前 1);升级只做加法。
**没有** `local_meta` 完整度表,`ListMessages` 也没有 `revoked/pending` 冗余列;
这些是设计稿字段,尚未实现。

### 写入路径

- core 产出 `StoreCmd`(UpsertMessages / PersistCursor / PersistTombstone /
  PersistPending / RemovePending)→ native driver 在存储线程同步调用
  `Store::apply`;落库与状态推进顺序发生。
- driver 在 `apply` 里拦截 `Reply::StoreCmd` 自己落盘,宿主无感;没有配
  `store.path` 时保持旧行为转交宿主。
- **已知缺口**:`StoreResult` 回执与 `Event::LocalStoreError` 未实现,"写失败上报、
  投递照常"还没有落地;写库失败当前静默,下次重拉幂等覆盖。

### 查询 API(实际实现)

控制协议:`Request.QueryMessages(26)` / `LocalStats(27)` / `ClearLocal(28)`,
对应 `Event.MessageQueryPage(21)` / `LocalStatsResult(22)` / `ClearedResult(23)`。

`QueryMessages` 字段:`conv / before_seq / before_ts / ts_from / ts_to / sender /
kind / query / limit / req_id`。

- `conv` 非空时按 `seq` 降序翻页,否则按 `ts` 降序;
- `limit` 被 clamp 到 **1–200**;结果按时间升序返回,带
  `has_more` / `next_before_seq` / `next_before_ts`;
- `StoredMessage` 字段:`conv / seq / ts / sender / kind / cmid / payload`。

**尚未实现**的查询字段:`revoked / revoked_by_seq / pending`、`oldest_local_seq /
newest_local_seq / contiguous / has_more_local`。当前只能查已落库记录,不合并未发送
消息,也不告诉 App 本地缓存是否连续。

### 全文检索:整段 body 的 LIKE

实际实现(`native/src/store.rs`)是:

```sql
WHERE CAST(body AS TEXT) LIKE '%<query>%'
```

即对整段 protobuf body 字节做子串匹配,不是只索引 `Content.text`;只用
`limit.clamp(1,200)` 控制返回量。**没有** `scan_limit`、查询超时、取消或
`truncated` 标志;`busy_timeout(2s)` 只是 SQLite 忙等超时,不是查询超时。

原设计边界(只索引文本、20 万行扫描上限、2s 超时、可取消、FTS5 trigram 升级)
保留为后续目标,**不要当成已实现**。LIKE 对中文 2 字词天然可用,代价是全表扫描。

### 清理与运维边界

- 默认永不淘汰;`ClearLocal` 只删 `msg` 表,`conv_state` / `pending` / `tombstone`
  不清理。
- 清理后 App 需重新从远端拉最近几页;没有 `local_meta` 完整度表,"本地是否连续"
  由 App 自己判断。
- `LocalStats` 给 App 做存储管理页:`msg_count / conv_count / pending_count /
  db_bytes`。空间告警由 App 负责,SDK 不做自动删除。
- 定期维护(WAL checkpoint、`incremental_vacuum`、FTS 维护)、损坏库改名 `.corrupt`、
  schema 前向迁移、`local_store_unavailable` 事件**均未实现**;当前只有
  `PRAGMA user_version` 的建表版本号。

### 迁移与恢复矩阵

| 情形 | 当前行为 / 设计目标 |
|---|---|
| schema_version 相同 | 直接打开(已实现) |
| 旧版本 | 设计目标:按内置迁移脚本前向迁移;当前 v1 只建表 |
| 版本更高(降级安装) | 设计目标:拒绝并清空本地库(消息可重建) |
| 本地库打不开/损坏 | 设计目标:改名 `.corrupt` 留证,新建空库,发事件提示需重建 |
| 本地库写满/写失败 | 设计目标:停止本地写入并上报;当前 driver 忽略错误 |
| 迁移/清库期间的查询 | 设计目标:返回 `local_store_unavailable`,不阻塞收发 |

### Web 的边界

P5 未实施,没有本地库。设计目标是消息类 `StoreCmd` / `QueryMessages` 返回
`Unsupported{feature:"local_store"}`,同步状态仅放 `sessionStorage`,不建
IndexedDB。见 [`2026-12-web-wasm.md`](../../plans/2026-12-web-wasm.md)。

## 怎么验证

```sh
cd sdk/rust && cargo test -p linkx-native      # store/api 单测
cd sdk/dart && dart test                       # 查询/统计/清理封装
sdk/dart/tool/real_gateway_probe.dart --store <dir>
```

真实链路探针覆盖:AUTH → Send → Delivered → SQLite 落盘 → `QueryMessages` 命中
cmid → `LocalStats` → `ClearLocal` 清空。存储健壮性(半写/断电/磁盘满/schema 迁移/
10 万条延迟)**尚未实施**,不能说已有覆盖。

## 相关

- SDK 总览与实现状态:[`overview.md`](overview.md)
- 控制协议 Request/Reply/StoreCmd:[`protocol.md`](protocol.md)
