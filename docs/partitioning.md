# conv_msg 的分区与归档

> 状态：**设计 v3，已实施**。2026-11-17 两轮决策后定稿：
> 热 90 天（滑动 + 月对齐封存）、冷 5 年（从 `ts` 起算）、归档器默认关、
> 冷数据进 **SeaweedFS**（MinIO SDK）、冷读是 **异步导出式**。
>
> 实现落在：`migrations/0007` + `0008` + `0016` + `0017`、`internal/archive/`、
> `cmd/archiver`、`internal/history/`（三个导出 RPC + HTTP 下载端点）、
> `internal/gateway/`（帧 12–15）。归档器只有 **`cmd/archiver` 独立进程**这一种
> 部署形态，core 不内嵌。验证见第 11 节。

## 0. 结论

| 项 | 决定 |
|---|---|
| 热表 `conv_msg` | `PARTITION BY HASH (conv_id)`，64 分区 |
| 热窗口 | **滑动** 90 天 + 月对齐封存（实际热区 90–121 天，见第 3 节） |
| 冷存储 | **对象存储**，S3 兼容；目标部署是 **SeaweedFS** |
| 对象存储 SDK | **`minio-go/v7`**。不用 AWS SDK（依赖树太重，本项目只要 Put/Get/Stat/Delete/Presign） |
| 凭证 | **配置文件**（`object_store.access_key` / `secret_key`），不走环境变量 |
| 冷索引 | PG 三张小表：`conv_msg_cold_index`（活对象）+ `conv_msg_cold_floor`（已清理水位）+ `conv_msg_cold_export`（导出任务） |
| 归档器 | **独立进程 `cmd/archiver`**，`archive.enabled` **默认 false**；不起它就没人归档/GC/导出 |
| 保留 | 冷数据 5 年，**从 `ts`（数据产生时间）起算**；到期删对象 + 删索引 + 写 floor |
| 普通历史 | **只查热表**，单表单语句；响应带 `older` 状态 |
| 冷读 | **异步导出**：建任务 → worker 裁剪归档对象 → 落导出对象 → 客户端 HTTP 下载。**不阻塞普通翻页** |

## 1. 约束：代码里已经定死的事实

**F1 所有读都是「会话 + seq 范围」。** 三个查询（`LoadRange` / `LoadAfter` / `Load`）加 `MaxSeq`，条件永远是 `conv_id = ? AND seq ? ?`。分区裁剪必须发生在 `conv_id` 上。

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

所以在第 91 天拉最近 7 天，**必然全部在热表**：边界永远不早于 90 天前，而月对齐只会让边界更靠后。跨介质只发生在「往回翻超过 ~90 天」——那正是异步导出的场景，是显式的客户端动作，不是普通翻页的意外。

**归档进度落后不产生空洞。** 某行 `ts < cutoff` 但归档器还没搬到它，它就还在热表——热表是权威，冷索引是补充。任何时刻「这行在哪」由索引表是否存在对应对象决定，而索引行与热表删除在同一个 PG 事务里提交（第 6 节），不存在两边都没有的瞬间。

## 4. 冷存储：SeaweedFS

**布局：**

```
<bucket>/<prefix>/<conv 前缀两位>/<conv_id>/<YYYY-MM>.<from_seq>-<to_seq>.jsonl.zst   归档对象
<bucket>/<prefix>/export/<conv 前缀两位>/<conv_id>/<task_id>.jsonl.gz                导出对象
例：linkx-cold/v1/7f/g:10086/2026-07.1024-8891.jsonl.zst
```

- **每会话每月一个归档对象**（迟到行会产生同月的第二个小对象，见第 6 节）。
- conv 前缀两位（哈希前两位）打散目录。SeaweedFS 的 filer 虽然能扛平铺，但对象一多，列目录和运维排查都会退化；两位前缀是零成本的保险。
- **为什么按会话而不是按时间混合**：冷读永远是「一个会话的一个 seq 段」，按会话组织意味着一次导出只打开需要的对象；混合对象的每次读取都要扫别人的数据。
- **归档格式 JSONL + zstd**：每行一个消息 JSON（`seq/sender/kind/body/ts`，body 是 base64）。zstd 由 franz-go 的传递依赖 `klauspost/compress` 提供，不新增模块；JSONL 可读、可直接用命令行排查。代价是比列存大 ~2 倍、解析 CPU 更高——冷读频率低，可以接受。将来要做分析型查询再换 parquet。
- **导出格式 JSONL + gzip**（注意与归档不同）：导出对象是给客户端解码的，gzip 在移动端、浏览器、标准库里都是白送的，zstd 不是。导出对象只活 24 小时，压缩率差异无所谓。**内部存储优化压缩率，对外交付优化可解码性。**

**SDK 选择：`github.com/minio/minio-go/v7`。**

- SeaweedFS 暴露的是 S3 API，minio-go 对它验证过；MinIO 自己的客户端只做一件事，依赖树干净（`minio-go` + `klauspost/compress` + 标准库）。
- AWS SDK v2 会拖进 `smithy-go`、`aws-sdk-go-v2/internal/*` 一大串，且它的凭据链默认会去读 IMDS/环境变量——我们要的是「配置文件写明就完事」，那套链式解析是负担。
- 仍然套一层 `BlobStore` 窄接口，minio-go 是唯一实现。换云商只换实现。

```go
// archive/blob.go
type BlobStore interface {
    Put(ctx context.Context, key string, r io.Reader, size int64) error
    Get(ctx context.Context, key string) (io.ReadCloser, error)
    Stat(ctx context.Context, key string) (size int64, err error)
    Delete(ctx context.Context, key string) error
}
```

`Put` 显式带 `size`：归档对象在内存里拼完才知道多大，流式的 `-1` 会触发 multipart，对这个场景没必要。

**凭证**：配置文件。`object_store.{endpoint, bucket, access_key, secret_key, region, secure, prefix}`。归档器与 API 服务读同一份（导出任务要在同一个 bucket 里写）。配置里出现 `secret_key` 是既定选择——SeaweedFS 通常是内网自建，密钥由部署方写入只读配置文件；要做密钥轮换再引入外部密钥管理，现在不做。

## 5. PG 侧加三张小表

```sql
-- 活着的冷对象目录。一行 = 一个归档对象。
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

-- 导出任务。一行 = 一次客户端冷读请求。
CREATE TABLE conv_msg_cold_export (
    task_id          text   PRIMARY KEY,
    conv_id          text   NOT NULL,
    uid              bigint NOT NULL,
    direction        smallint NOT NULL,   -- 1=BACKWARD 2=FORWARD
    anchor_seq       bigint NOT NULL,     -- 裁剪后的实际锚点
    max_msgs         int    NOT NULL,
    status           smallint NOT NULL,   -- 0=PENDING 1=RUNNING 2=READY 3=FAILED
    object_key       text,
    rows             bigint NOT NULL DEFAULT 0,
    bytes            bigint NOT NULL DEFAULT 0,
    first_seq        bigint,
    last_seq         bigint,
    has_more_cold    boolean NOT NULL DEFAULT false,
    token            text,                -- 下载令牌(随机 32B hex)
    token_expires_at bigint,
    object_expires_at bigint,
    attempts         int    NOT NULL DEFAULT 0,
    error            text,
    created_at       bigint NOT NULL,
    updated_at       bigint NOT NULL
);

-- worker 的队列扫描：只扫未终结的任务。
CREATE INDEX conv_msg_cold_export_queue
    ON conv_msg_cold_export (status, updated_at)
    WHERE status IN (0, 1);

-- 去重窗口：同一 (conv, uid, 参数) 10 分钟内不重复建任务。
CREATE INDEX conv_msg_cold_export_dedup
    ON conv_msg_cold_export (conv_id, uid, created_at DESC);
```

- 索引表尺寸：每 conv 每月 ~1 行。100 万活跃会话 × 60 个月 = 6000 万行 × ~120B ≈ 7GB，可以接受；更大量级时改成「每 conv 一行 + 月份→段 的 JSONB」，先不做。
- floor 每 conv 至多一行，有界。保留它只为一个目的：把「没有更早的了」和「有但已过 5 年删了」区分开（第 8 节）。
- 导出任务表是**临时数据**，不是账本：READY 的行 7 天后删（连带对象），FAILED 的 1 天后删。表只装「进行中 + 最近一小段」，不会长大——这是它和上面两张表的根本区别。清理由 GC 做（第 6 节末尾）。
- 产物本身比行短命：`object_expires_at` 24 小时。过了就删对象、**留着行**——客户端拿着 `task_id` 回来时看到的是 `READY + rows>0 + 无下载地址`，据此重建任务；行也删掉的话它只能得到 404，分不清「过期」和「从未存在」。

## 6. 归档协议：对象先写，PG 后提交

**顺序就是正确性。** 反过来的话（先删热表再写对象/索引），崩溃会留下「索引指不到的对象」或「哪儿都没有的行」。

单次运行（`cmd/archiver -once` 与常驻循环共用）：

1. 算 `cutoff = now - hot_window`；选出所有「整个月早于 cutoff」的封存月（通常 1 个，落后补跑时多个）。
2. 对每个封存月，对 64 个热分区：找出该月有数据的 `conv_id`（`(ts, conv_id)` 索引上做 index-only 扫描后去重）。
3. 对每个 (conv, 月)：读出该 conv 该月仍在热表的全部行（`conv_id` 主键前缀 + `ts` 过滤）→ 序列化 → `Put` 对象（key 由 `min(seq),max(seq)` 决定）→ `Stat` 校验 size 一致。
4. **单事务**：`INSERT` 索引行 + `DELETE` 对应的热表行。
5. 批间节流；conv 列表按 keyset 分页，每页 200 个（`BatchConvs`），
   循环翻页直到该分区该月没有更多 conv——不是单轮只处理 200 个。

**崩溃语义：**

| 崩溃点 | 结果 |
|---|---|
| Put 之前 | 无变化，下次重来 |
| Put 之后、事务提交前 | 留下孤儿对象；下次重跑按相同 key 覆盖写，幂等；事务提交后不再有孤儿 |
| 事务提交后 | 完成 |

**迟到的旧行**（store 消费者长时间落后，`ts` 属于已封存月的行晚到）：下一次运行会再次扫到该封存月，这行构成同 (conv, 月) 的第二个对象（key 里的 seq 段不同），索引多一行。冷读按 seq 段归并，无影响。数量应极少，超过阈值告警。

### 6.1 GC：四件事，一条保守规则

`cmd/archiver -mode=gc`（`-once` 跑一轮）。它删四类东西，来源各不相同：

| 删什么 | 判据 | 为什么会有 |
|---|---|---|
| 过期导出产物 | `object_expires_at` 到期 | 纯粹是漏做：列早就写进任务行了 |
| 过期导出任务行 | READY 7 天 / FAILED 1 天 | 临时状态表，不清会随每次冷读增长 |
| 孤儿对象 | 在 bucket 里、没有任何行引用 | Put 成功但 PG 事务失败；`ON CONFLICT` 换 key 留下的旧对象 |
| 悬空索引 | 索引行在、对象没了 | purge「先删对象再删索引」中间崩了 |

前两类是回收空间。第四类改的是**读路径会看到的状态**：索引行留着会让 `older` 一直答 `ARCHIVED`，客户端于是建一个必然失败的导出任务（worker 报 `cold_data_expired`，但没人会去看）。所以 GC 不只删行，还要把 floor 推到这一行的 `to_seq` —— 两件事必须同一个事务，只删行会让 `older` 退回 `NONE`，那是谎报「到底了」。

**GC 与保留期 purge 是仅有的两条删除路径**（`Writer.purge` 删过期冷对象与索引，
GC 删四类残留）；GC 的规则必须保守到「看不懂就放过」。三条护栏：

- **key 形状不认识就不动**。归档对象是 `<2 hex>/<conv>/<YYYY-MM>.<from>-<to>.jsonl.zst`，导出对象是 `export/<2 hex>/<conv>/<task_id>.jsonl.gz`，其余一律跳过。同一个 bucket 里可能有别的系统写的东西，也可能是将来新增的对象类型，而这个版本的 GC 不认识它。
- **太新的孤儿不动**（默认 7 天）。`archiveConv` 是「先 Put 再提交事务」，中间那几秒对象在索引里查不到 —— 它看起来就是孤儿。
- **`Stat` 报的不是「不存在」就不动**。存储抖动、权限、超时都会让「对象不存在」变成一个没有证据的猜测，而据此删索引就是不可恢复的数据丢失。

反向验证过两条：把 key 形状判定短路 → 「看不懂的对象被删了」变红；让悬空索引只删行不推水位 → 「floor 没写」变红。



## 7. 读路径：普通历史只碰热表，冷读是异步导出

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

**FORWARD 的一个例外要显式处理。** 客户端断线重连带着的 `after` 可能落在冷区（离线超过 90 天）。此时热表的 `seq > after` 从热区最小 seq 开始返回——中间隔着冷数据，直接返回就是造空洞。规则：`after < 热表该会话最小 seq` 且索引覆盖中间段时，`List(FORWARD)` 返回空页 + `older=ARCHIVED` + `gap_in_cold=true`，客户端先建导出任务把缺口补到热区边界，再调普通 `List`。

**`ARCHIVED` 是「有，但要另走一趟」，不是「立刻给你」。** 这个区分现在由异步导出放大成了一次状态机，客户端必须接受「历史可能是异步到达的」——这是选择异步导出式换来的代价，也换来了普通翻页的延迟不被对象存储污染。

### 7.2 冷读：异步导出（三个 RPC + 一个 HTTP 端点）

```proto
enum ExportStatus {
  EXPORT_STATUS_UNSPECIFIED = 0;
  EXPORT_STATUS_PENDING = 1;   // 已受理，排队
  EXPORT_STATUS_RUNNING = 2;   // worker 正在从归档对象拼接
  EXPORT_STATUS_READY = 3;     // 导出对象已落，可下载
  EXPORT_STATUS_FAILED = 4;    // 重试耗尽，error 有原因
}

message ExportTask {
  string task_id = 1;
  ExportStatus status = 2;
  int64 rows = 3;              // 导出的消息条数
  int64 bytes = 4;             // 导出对象大小
  int64 first_seq = 5;         // 本次覆盖的 seq 区间(闭区间)
  int64 last_seq = 6;
  bool has_more_cold = 7;      // 该区间之外还有更冷的，需要再建一个任务
  string download_path = 8;    // 相对路径，如 /v1/cold/export/<task_id>
  string download_token = 9;   // 下载令牌，仅 READY 时非空
  int64 token_expires_at = 10;
  int64 object_expires_at = 11;
  string error = 12;
}

message CreateExportRequest {
  int64 uid = 1;               // 由上层认证后填入
  string conv = 2;
  Direction direction = 3;
  int64 seq = 4;               // 语义同 List.seq；0 = 从冷区边界开始
  int32 limit = 5;             // 最多多少条，0 取默认 500，上限 5000
}
message CreateExportResponse { ExportTask task = 1; }

message GetExportRequest { int64 uid = 1; string task_id = 2; }
message GetExportResponse { ExportTask task = 1; }

message RefreshExportRequest { int64 uid = 1; string task_id = 2; }
message RefreshExportResponse { ExportTask task = 1; }

rpc CreateExport(CreateExportRequest) returns (CreateExportResponse);
rpc GetExport(GetExportRequest) returns (GetExportResponse);
rpc RefreshExport(RefreshExportRequest) returns (RefreshExportResponse);  // 重签 token
```

**为什么是三个 RPC 而不是一个 `LoadCold` 同步返回**（这是本轮的核心改动）：

- 同步版要在 gRPC 响应里塞消息，就必然受 4MB 默认消息上限和 15s 超时约束，一次最多三四个对象、几百条；客户端想拉半年历史就只能翻几十次页，每次都在等对象 IO。
- 异步版把「计算」和「交付」拆开：worker 慢慢拼，客户端拿一个文件，本地随便翻。代价是协议多三态，收益是冷路径彻底不参与热路径的延迟与容量模型。
- 导出结果落对象存储，**顺带得到可重试性**：网络断了重下文件，不必重跑查询。

**网关侧帧命令**：`CMD_HISTORY_EXPORT_CREATE`(12) / `CMD_HISTORY_EXPORT_CREATE_RESULT`(13) / `CMD_HISTORY_EXPORT_GET`(14) / `CMD_HISTORY_EXPORT_GET_RESULT`(15)。`uid` 仍由网关从连接取，客户端不能自报。**大文件不走网关**——帧上限 64KB，走网关等于自己造一个分段协议。

**下载走独立 HTTP 端点**（`cold_http.addr`，**没有默认值**：不配置就不启动；
e2e 示例用 `:9095`）：

```
GET /v1/cold/export/{task_id}
Authorization: Bearer <download_token>
→ 200 application/gzip（流式）
→ 404 令牌无效 / 令牌过期 / 任务不存在  → 调 RefreshExport 重签
→ 410 产物已被 GC 删掉                  → 重建任务(重签没用)
→ 403 权限已失效(退群了)
```

**404 与 410 必须分开。** 前者是「票过期了，换一张」——`RefreshExport` 一条 UPDATE 就解决；后者是「东西没了」，重签再多次也下不到。压成一个码会让客户端只能一律重建任务，而重建一个刚过期的任务纯属浪费。

**为什么是服务端代理下载，不是 presigned URL**：

1. 对象存储通常是内网 SeaweedFS，移动端根本够不着；把 endpoint 下发给客户端等于把部署拓扑塞进协议。
2. 走代理，**权限在下载那一刻重新校验**（`CanAccess`）。presigned URL 签出去之后无法撤回——用户被踢出群了，URL 还剩 50 分钟有效。
3. 代价是服务端出带宽。冷读是低频操作，这个代价可接受；真扛不住再上 CDN 或 presigned，接口形状不变。

**Token 的语义**：`CreateExport`/`RefreshExport` 返回的随机串，存在任务行里，绑定 `(task_id, uid)`，TTL 1 小时。它不是身份凭证——下载端点校验 token 后仍要查 `conv_msg_cold_export.uid` 并用它做 `CanAccess`。token 只回答「这张票是不是这个任务的」，不回答「你是谁」。

**TTL 短是因为有重签。** 客户端隔一夜回来下载会拿到 404，调 `RefreshExport` 换一张票。重签是 `SET token=...` 一条 UPDATE，**旧令牌立刻失效**——允许多个有效令牌意味着泄漏面随重签次数线性增长。`tokenTTL` 是常量而不是配置项：需要调它的时候，先想清楚是不是该改成「每个任务独立 TTL」。

**导出 worker 的流程**（跑在 `cmd/archiver` 里，与归档 loop 并列）：

1. 抢任务：`UPDATE ... SET status=1, updated_at=now, attempts=attempts+1 WHERE task_id IN (SELECT ... WHERE status=0 ORDER BY created_at LIMIT n FOR UPDATE SKIP LOCKED) RETURNING *`。全局并发默认 4。
2. 权限复核：`CanAccess(conv, uid)`。失败直接 `FAILED / permission_denied`——建任务到执行之间用户可能已退群。
3. 查 `conv_msg_cold_index` 取相交对象：BACKWARD 按 `to_seq DESC`、FORWARD 按 `from_seq ASC`，**单任务最多 8 个对象**。
4. 逐个 `Get` → 解压 → 解析 → 按 `seq` 与方向过滤 → 累积到 `limit`（跨对象拼接，凑满即停）。同一会话的对象之间 seq **不重叠**（每次归档删掉搬走的热行，下次不会重复导出），所以不需要去重逻辑——这点与「热表 + 冷表」的拼接不同，见第 7.3 节。
5. 排序（一律 seq 升序，与 `List` 一致）→ 序列化 → gzip → `Put` 导出对象 → `Stat` 校验。
6. 单事务更新任务行：`status=2`、`rows`、`bytes`、`first_seq`、`last_seq`、`has_more_cold`、`object_key`、`token`、`token_expires_at = now+1h`、`object_expires_at = now+24h`。
7. 失败：`attempts < 3` 则退回 `PENDING`（带 30s 退避，靠 `updated_at` 判断）；否则 `FAILED` + `error`。

**租约与崩溃**：RUNNING 且 `updated_at` 超过 5 分钟未更新 → 视为 worker 崩溃，重置为 `PENDING`。所以 worker 在处理长任务时必须定期 `updated_at=now`（心跳，`leaseTTL/3`，约 100s）。`attempts` 到 3 次后放弃。

**去重窗口**：`CreateExport` 先查「最近 10 分钟内同 `(conv, uid, direction, anchor_seq, max_msgs)` 且 `status != FAILED` 的任务」，命中直接返回它。客户端重试、双击、断线重连都不会刷出多个任务。

**裁剪 anchor**：如果 `anchor_seq` 落在热区（`> cold_max_seq`）或 0，服务端将其裁到冷区边界——客户端是在 `List` 返回 `ARCHIVED` 之后才来的，正常情况 anchor 就是冷热边界；裁剪是防御，不是常规路径。

**`has_more_cold` 的语义**：本次导出已经把「8 个对象 / `limit` 条」用满，且按方向还有更冷的对象未被读取。客户端拿 `last_seq`（BACKWARD）或 `first_seq`（FORWARD）作为下一个任务的 `anchor_seq` 继续。**不设「一个任务导完全部」**：那会让单任务耗时和失败成本随会话年龄线性增长，5 年的会话能跑十几分钟。

**通知**：本轮只做轮询（客户端每 1–2 秒 `GetExport`）。推送导出完成需要「系统通知」这个概念，项目现在只有会话内推送，硬塞一条 conv_event 会让用户看到一条不该有的消息。留扩展位：任务完成时写 outbox，将来接系统通知直接消费。

### 7.3 为什么不做「普通历史自动跨介质」

- 对象存储没有事务快照。热表的语句级快照在跨介质时不成立，要自己证明两段拼接不重不漏——v1 的设计推演过，FORWARD 方向存在真实的空洞窗口（归档提交落在两次查询之间）。异步导出天然回避这个问题：**导出的是归档对象，不是热表**，两次介质之间没有共享区间（第 7.2 节第 4 步）。
- 冷路径延迟是热读的两个数量级，混进同一接口会把 p99 拖垮，且失败模式不同（对象 404 / 超时 / 需要重试）。分开后普通路径保持单表单语句，正确性是白送的。

## 8. 保留 5 年与 EXPIRED

- **5 年从 `ts` 起算**（数据产生时间，不是归档时间）。归档器默认每小时运行一轮（`archive.interval`）；封存月内所有行 `ts < now - 5y` 后，purge 阶段：`Delete` 对象 → 删索引行 → `upsert` 一行 floor（`purged_before_seq = max(to_seq)`）。
- 用 `ts` 而不是归档时间的原因：用户看到的是「这条消息多老了」，不是「它什么时候被搬走」。归档器停摆一周，从归档时间起算会把这批数据悄悄续命一周。
- floor 让 `older` 能回答 `EXPIRED`：请求的 anchor 比所有活对象更早、但 floor 覆盖它 → 数据存在过、已清理。
- 5 年内不可恢复的删除（用户注销/会话解散）走另一条路径：`DELETE by conv_id`（热表裁剪到 1 个分区，冷对象按 conv 前缀直接删目录）。不在本篇范围。

## 9. 实施清单（已全部完成）

1. ✅ `migrations/0007_msg_partition.sql`：热表分区化（rename → create + 64 分区 → copy → drop）+ `ts` 索引。
2. ✅ `migrations/0008_cold.sql`：`conv_msg_cold_index` + `conv_msg_cold_floor` + `conv_msg_cold_export`。
3. ✅ `archive/` 包：`BlobStore`(minio-go) / `Layout` / `Codec` / `Writer` / `Exporter` / `Tasks` / `Index` / `Collector`(GC)。
4. ✅ `cmd/archiver`：归档 loop + 导出 loop + GC loop，`-once` 跑一轮归档（`-mode=gc` 跑一轮 GC），`-mode=export` 只跑导出。
5. ✅ `history/`：`ListResponse` 的 `older`/`gap_in_cold`；三个导出 RPC；HTTP 下载 handler。
6. ✅ `gateway/`：`HistoryResult` 透传 `older`/`gap_in_cold`；帧 12–15；新增 `ERROR_CODE_NOT_FOUND`。
7. ✅ 配置：`object_store.*`、`cold_http.addr`（`cmd/core` 与 `cmd/ingress` 各一份）。
8. ✅ e2e：compose 加 SeaweedFS（`-s3` + 显式 s3.config）；`-archive` 专项 25 条断言（含 RefreshExport 端到端 5 条、GC 段 8 条）。

实现时与本文档的三处差异：

- **网关只有一个 GET 帧**。`RefreshExport` 是独立 RPC（buf 要求每个 RPC 有自己的请求类型），但网关侧用 `ExportGetRequest.refresh` 一个 bool 切换，不再多占一对命令字。
- **`CreateExport` 不裁剪 anchor**。第 7.2 节说「锚点落在热区时裁到冷区边界」；实际按方向过滤（`seq < anchor` / `seq > anchor`）就够了，锚点落在热区时自然取全部冷数据 —— 行为等价，少一处可能算错的边界。真正的防御是 `List` 的 `older` 判定。
- **空结果的任务仍然 READY**。冷索引已经清空时，导出 worker 产出一个 `rows=0` 的就绪任务而不是失败 —— 客户端按 `rows=0` 判断「真的没有了」，`older=EXPIRED` 已经回答了「为什么没有」。

## 10. 已确认的决策（2026-11-17）

| 问题 | 结论 |
|---|---|
| 对象存储 | **SeaweedFS**，用 **minio-go/v7**，凭证在配置文件 |
| 冷读形态 | **异步导出**（建任务 → 轮询 → HTTP 下载） |
| 5 年保留起算点 | **`ts`（数据产生时间）** |
| 封存粒度 | **月对齐**（接受热区 90–121 天浮动） |

以下仍是实施时的开放项，不阻塞设计：

1. 导出并发默认 4，需要按实际对象存储吞吐调；先做成配置。
2. 单任务最多 8 个归档对象 / 5000 条，超了让客户端多建任务。数字待实测校准。
3. 下载端点是否要 Range 支持（断点续传）。导出对象通常 < 10MB，先不做。
4. 系统通知（导出完成推送）留 outbox 扩展位，本轮实现轮询。

## 11. 验证结果

已跑过的（`go test -race ./...` + e2e）：

- **集成测试**（`PG_TEST_DSN` + 真实 SeaweedFS，9 个）：归档只搬封存月、重复跑无副作用、`Put` 失败热表不动、导出 BACKWARD/FORWARD、`limit` 截断与 `has_more_cold` 续拉、权限拒绝、去重窗口、任务归属、purge 写 floor。
- **`Index.Older` 三态**：空库 → NONE；有活对象 → ARCHIVED；purge 后 → EXPIRED。另外验了「锚点 1 时不算有更早的」（`from_seq < anchor` 这个判据）。
- **读路径单元测试**：`has_more=true` 时不查冷区；冷区查询失败时不影响本页；`gap_in_cold` 只在 `older=ARCHIVED` 时置；**热表空页且 older=ARCHIVED**（会话全部归档后 `List` 返回空，但必须告诉客户端去冷区）。
- **下载端点**：令牌有效 / 缺失 / 无效 / 对象过期 410 / 退群后 403 / POST 405。
- **反向验证两条**：① 把归档改成「先删热行后写对象」，`Put` 失败用例变红（热行已删，数据丢了）；② 去掉导出的 `CanAccess`，退群用例变红（下载成功）。
- **e2e `-archive` 专项 25 条**（形态 A 与形态 B 各跑一遍）：建群发 10 条 → 改 `ts` → 跑 `archiver -once` → 热表空 + `older=ARCHIVED` → 建导出 → 轮询 READY → HTTP 下载解压比对 → 续拉到底 → 非成员 FORBIDDEN → 错误令牌 404 → purge 后 `older=EXPIRED` → 旧导出对象仍可下载 → 冷区空后新任务 `rows=0`。
- **回归**：形态 A / B 的标准套件 52 条在分区表上重跑通过。

未覆盖、留给生产前：

- **崩溃幂等**只做了「Put 失败」这一侧，没有真的在 Put 与事务提交之间杀进程。补它需要故障注入点，代价大于收益 —— 崩溃的后果（孤儿对象）由 GC 兜底，而「数据丢失」那一侧已经被反向验证守住了。
- ~~**导出对象的 24 小时 GC**~~ → 已实现（`archive.Collector`，见 6.1），连孤儿对象与悬空索引一起。
- ~~**token 过期后 `RefreshExport` 重签**只有单元测试~~ → 已端到端验：e2e 改库把 `token_expires_at` 置 0（不真的等一小时），断言「过期 404 → 重签换新票 → 新票能下且内容一致 → 旧票失效 → 别人的任务 FORBIDDEN」。
