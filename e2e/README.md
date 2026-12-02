# 端到端验证

两个部署形态 × 五个中间件(PG / Redis / NATS / Kafka / SeaweedFS),同一个
断言套件(`bin/e2e`,52 条)。它验的是单元测试覆盖不到的那层:**协议在两端
解释是否一致、异步链路的时序、配置装配**。

- **形态 A**:core(内嵌 store 消费者与 pusher)+ gateway,两个进程。
- **形态 B**:ingress + sequencer + store + pusher + gateway,五个进程,
  各自独立扩缩容。

两种形态用的断言完全一样 —— 形态换的只是进程边界,行为不该有任何差别。

这里的东西需要一个能跑容器和长驻进程的环境。e2e.yml 已经用 docker compose
在每日定时任务里跑(以及手动触发),但**不在每次 PR 的必跑路径上** —— 一次
e2e 要起六个中间件与五个进程,几分钟起步,不适合拦每个提交。

## 起环境

```bash
cd e2e

# 1. 中间件。端口都在 5xxxx 段,避免和本机 dev 服务撞上。
docker compose up -d
# Kafka 要十几秒才 accept 连接,等它:
until docker exec linkx-e2e-kafka-1 /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server localhost:29092 --list >/dev/null 2>&1; do sleep 2; done

# 2. 编译。形态 A 只要前两个 + e2e;形态 B 还要后三个。
go build -o bin/core      ../cmd/core
go build -o bin/gateway   ../cmd/gateway
go build -o bin/ingress   ../cmd/ingress
go build -o bin/sequencer ../cmd/sequencer
go build -o bin/store     ../cmd/store
go build -o bin/pusher    ../cmd/pusher
go build -o bin/authmock  ../cmd/authmock
go build -o bin/media     ../cmd/media
go build -o bin/e2e       .
# 归档器:标准套件不需要它,跑归档专项时才起。
go build -o bin/archiver  ../cmd/archiver

# 3. 建表 + 建 topic(64 分区,LogAppendTime),顺带生成网关的 TLS 证书
./reset.sh --keep

# 4a. 形态 A:两个进程 + 认证服务,各开一个终端
./bin/authmock -config authmock.json   # 认证服务的参考实现:网关的 auth_service 指向它
./bin/media    -config media.json      # 媒体上传/下载(上传 → 发消息 → 下载的用例依赖它)
./bin/core    -config core.json     # 内嵌 store 消费者与 pusher
./bin/gateway -config gateway.json

# 4b. 形态 B:五个进程。core 不起;gateway 的 core_addr 指向 ingress(:9090)
# authmock 沿用 4a 起的那个,不用重复。
./bin/ingress   -config ingress.json    # Send / 历史 / 会话管理,网关的下游
./bin/sequencer -config sequencer.json  # raw → kafka-seq
./bin/store     -config store.json      # 落库
./bin/pusher    -config pusher.json     # 推送
./bin/gateway   -config gateway.json

# 5. 跑(两种形态都是这 52 条)
./bin/e2e

# 6.(可选)端到端压测基线。口径与基线数字见 docs/bench.md。
#    单连接串行(单用户往返下限):
./bin/e2e -bench 1000
#    多连接并发(系统吞吐/饱和点;需要 authmock.json 预置的会话对 token):
./bin/e2e -bench-conns 64 -bench-per-conn 100 -bench-inflight 16
```

`reset.sh` 不带 `--keep` 时会先 `killall` core / gateway / ingress / sequencer /
store / pusher / archiver —— 适合「跑第二遍」,没在跑的会跳过。
它同时清空 SeaweedFS 的 `linkx-cold` bucket:上一次跑留下的冷索引指向已被
删的库,不清的话索引/floor 的断言会看到上一轮的数据。
它重建 topic 不只是为了清数据:重跑时 PG 里的 sequencer 检查点被清掉,
它会从 raw offset 0 重新消费,**旧的 raw 记录会被当成新消息重新分配 seq**。

`reset.sh` 末尾会跑 `gencert.sh` 生成网关的自签证书(`tls/`,不进 git)。
**e2e 的网关一律启用 TLS**:这条路径如果只在单测里验证,「配置里的证书路径
能不能真的装上」就没人测。客户端跳过证书验证——验的是链路加密与协议共存,
PKI 归 `crypto/tls` 自己。要单独重建证书:`./gencert.sh`(已存在则跳过)。

## 端口

| 组件 | 端口 |
|---|---|
| PostgreSQL | 55432 |
| Redis(≥7.4) | 56379 |
| NATS | 54222 |
| Kafka(KRaft) | 57909 |
| SeaweedFS S3 | 58333 |
| SeaweedFS master | 59333 |
| core gRPC(形态 A) | 9090 |
| ingress gRPC(形态 B) | 9090 |
| gateway 长连接 | 8080 |
| authmock gRPC | 9100 |
| authmock 管理 | 9101 |
| media HTTP | 8200 |
| admin gRPC(core/ingress) | 9290 |
| gateway 推送 gRPC | 9091 |
| 指标/健康端点 | 59701–59708(按进程,见各 `*.json` 的 `obs.metrics.listen`) |

形态 A 的 core 与形态 B 的 ingress 都监听 9090:gateway 的 `core_addr` 不用改,
两种形态切换对网关零配置。sequencer / store / pusher 没有监听端口,只消费。

## 归档器(可选)

```bash
./bin/archiver -config archiver.json -once              # 跑一轮归档就退出
./bin/archiver -config archiver.json -once -mode=gc     # 跑一轮 GC 就退出
./bin/archiver -config archiver.json                    # 常驻:归档 + 导出 + GC
./bin/archiver -config archiver.json -mode=export       # 只跑导出
./bin/archiver -config archiver.json -mode=gc           # 只跑 GC
```

标准套件的 52 条不需要它。要手工看归档效果,把消息的时间戳挪老再跑一轮:

```sql
-- 注意 100*86400*1000 在 PG 里是 integer 运算,会溢出报
-- "integer out of range"。必须显式转 bigint。
UPDATE conv_msg SET ts = ts - 100::bigint*86400*1000 WHERE conv_id = 'g:e2e';
```

`archiver.json` 的 `hot_window` 是 72h、`retention` 是 5 年 —— 前者让「两个月前」
的数据可封存,后者保证刚归档的对象不会被同一轮 purge 掉。把 retention 调小
(比如 `720h`)反而能让 purge 立刻生效,那是验 `EXPIRED` 的快捷方式。

## 验的清单

| # | 场景 | 关注点 |
|---|---|---|
| 1 | 建群、加人 | ConvService 与投递链路的状态是同一份 |
| 2 | 入群事件的 seq 小于随后发的消息 | 「先发消息后显示入群」的回归点 |
| 3 | 推送给发送者和接收者 | 多端同步;发送者自己也会收到 |
| 4 | 拉历史 = 事件 + 消息 | 两条路径写的是同一张表 |
| 5 | 非成员拉历史 → FORBIDDEN | 权限在服务端判,网关只透传 uid |
| 6 | 退群后拉历史 → FORBIDDEN | 退群 = 放弃这个会话 |
| 7 | 单聊不落 conv 表但历史可读 | conv_id 解析与成员校验是两条路 |
| 8 | 同 cmid 重发拿回原 seq | sequencer 去重 |
| 9 | FORWARD 从 0 拉 | 断线补缺口 |
| 10 | 连续发 10 条 seq 无空洞 | 会话内定序 |
| 11 | limit=3 翻页翻到 seq=1 | 分页边界与 has_more |
| 12 | 4 条 20KB 触发帧预算截断 | 截断方向必须保留最新的 |

第 12 条是端到端才发现的:网关的 `clipHistory` 原来一律从尾部砍,而 BACKWARD
翻页是往回翻的 —— 被砍掉的那些 seq 比客户端手里的最小值还小,再也不会被
请求到。现在按方向砍,单元测试里也补了 FORWARD 的反向用例。

## 手工验过的两件事

`e2e -hold 40s` 认证后保持连接,期间从外部观察 Redis:

```bash
docker exec linkx-e2e-redis-1 redis-cli --scan --pattern 'online:*'
# online:1001
docker exec linkx-e2e-redis-1 redis-cli HVALS online:1001
# 127.0.0.1:9091        ← gateway_addr
docker exec linkx-e2e-redis-1 redis-cli HTTL online:1001 FIELDS 1 <sid>
# 8                     ← presence_ttl=10s、refresh=3s
```

- **连接关闭后 key 立刻消失**(走 HDEL,不等 TTL):全客户端退出后 `DBSIZE` = 0。
- **`kill -9` 网关后 TTL 兜底**:在线记录在约 12s 后消失(TTL 10s)。

## S1 客户端能力套件（`./bin/e2e -s1`）

标准拓扑(形态 A 或 B)起来后可选跑,验 2026-11-26 新增的三条客户端命令:

- `CMD_CONV_MEMBERS`:群成员列表(含群资料),成员可看、非成员被拒;
- `CMD_PROFILES`:批量用户资料(先经 gRPC `UpsertProfiles` 写入,断言
  客户端读到昵称/头像、未同步 uid 被跳过、空请求回空);
- `ConvOp.update_info` + `ConvOpCreate.name`:改名/公告、群主可改、
  普通成员被拒、改名后另一个成员的 `Dialogs` 也能看到新名字。

```bash
./bin/e2e -s1
```

它同时验了网关的权限映射(非成员 FORBIDDEN、空参数 BAD_REQUEST、
不存在的群 NOT_FOUND)。

## 离线触达套件（`./bin/e2e -offline`）

验 S3 的离线推送钩子:收件人离线时,pusher 把一条轻量事件发到 NATS
(`linkx.push.offline`),由推送网关决定走哪个厂商通道。

```bash
./bin/e2e -offline
```

断言:bob 离线 → alice 发 @bob 文本 → 事件到达且 `uid/conv/seq/preview/
mention/sender/ts/count` 正确;bob 上线后再发 → 不发事件;撤回不产生触达。
订阅者就是测试自己(NATS 非 JetStream,必须在发消息前订阅)。

## 多网关 + 崩溃套件（`./bin/e2e -multi`）

在标准套件之外,可选地跑一组双网关 + 进程崩溃的断言。前提:标准拓扑之外
再起一台网关(`gateway2.json`,监听 8081/9092),以及一台 sequencer
(`sequencer.json`);ingress / store / pusher / gateway(gw1)与标准套件相同。

它验的四个场景:

1. **双网关路由**。alice 在 gw1、bob 在 gw2(不同 device 名 —— gwx 顶号键
   是 `(uid, device)`,且只在单网关 Registry 内生效),跨网关单聊、双向推送。
2. **故障隔离**。gw2 `kill -9`:bob 的连接断开,alice 不受影响;Redis 里
   bob 的 field 靠 TTL 兜底消失,alice 的还在。
3. **恢复**。gw2 重启、bob 重连后,alice 发的新消息**第一次尝试即送达**。
4. **pushclient 的 drop 语义**。这是第 3 条背后的修复:网关不可达期间,
   池化连接进入 gRPC 重连退避(最长 2 分钟),期间所有推送白白失败 ——
   一次故障被连接池放大成一条远比故障长的投递失败窗口。现在传输层失败
   时丢弃池化连接,下一条推送全新拨号。

`gateway2.json` 的 `device` 相关配置与 `gateway.json` 完全对称,token 表、
redis、presence_ttl 必须一致(同一个 uid 域、同一个在线状态库)。

## rebalance 套件（`./bin/e2e -rebalance`）

消费组扩缩容的真实验证（HANDOVER「没测的」清单第三条）。前提:形态 B 五进程
外部启动（ingress / sequencer / store / pusher / gateway），套件托管 pusher2
与 store2 —— 扩容对象、崩溃对象必须握在手里。

场景:

1. **pusher 扩容**:新成员加入,64 分区 32/32 分割;分割窗口(eager 协议下
   旧成员先全部 revoke)里发的消息照常送达。
2. **pusher 崩溃交接**:victim 会话靠实测选定 —— 候选会话发一条消息,用
   kafka-seq 的 log end offset 差值看分区归属,选中落在被 kill 成员名下的。
   `kill -9` 后立刻发消息,组内要跨过 10s session timeout 才踢人、交接、
   从已提交 offset 继续 —— 消息 25s 内送达,全量 FORWARD 连续。
3. **store 扩容/缩容**:同构。SIGTERM 走 LeaveGroup 立即回到单成员;
   kill -9 要等 session timeout。两条路径的时间预期不同,这是代码里
   「动态成员 + 处理完才提交」两个前提的直接结果。

## 归档与冷读套件（`./bin/e2e -archive -pg <dsn>`）

端到端验「热表 → 对象存储 → 异步导出 → HTTP 下载 → 过期」。它需要改库把
消息的 `ts` 挪到封存月，所以要多传一个 PG 地址（标准套件不连库，那是对的：
它只从客户端视角断言；这个套件要制造一个「三个月前」的世界，没有别的办法）。

```bash
# 拓扑与标准套件相同,外加一个只跑导出循环的归档器
./bin/core    -config core.json
./bin/gateway -config gateway.json
./bin/archiver -config archiver.json -mode export   # 常驻,消费导出任务

./bin/e2e -archive -pg "postgres://postgres:postgres@127.0.0.1:55432/linkx?sslmode=disable"
```

26 条断言，四段：

**归档与导出（主路径）**：建群发 10 条 → 把 `ts` 挪到 100 天前 →
`archiver -once` → 热表清空且 `older=ARCHIVED` → 建导出任务 → 轮询到 `READY` →
HTTP 下载并解压比对 → 续拉到底（`has_more_cold=false`）→ 非成员建导出
`FORBIDDEN` → 错误令牌 404 → `archiver-purge.json`（retention 1 秒）跑一轮后
`older=EXPIRED` → 已交付的导出对象仍可下载 → 冷区空后新任务返回 `rows=0`。

**重签（5 条）**：改库把 `token_expires_at` 置 0（不真的等一小时）→ 下载 404 →
`RefreshExport` 换新票（`task_id`/`rows`/区间不变，说明是重签不是新建）→
新票能下且内容一致 → 旧票失效 → 成员重签别人的任务 `FORBIDDEN`。

**GC（6 条）**：把产物置为过期 → 跑 `archiver -once -mode=gc` → 对象没了、
行留着、`object_key` 清空、下载 410（不是 404：重签没用，要重建任务）→
8 天前的 READY 行连对象一起删 → 孤儿对象删除、看不懂的对象不碰 →
悬空索引删行且水位推到 `to_seq`（`older` 从 `ARCHIVED` 变 `EXPIRED`）。

**一个必须知道的时间**：GC 的孤儿判定有宽限期（保护「刚 Put、事务还没提交」
的对象）。`archiver-gc.json` 把它设成 1 秒，所以套件里有一处
`time.Sleep(1200ms)` —— 对象的 `LastModified` 由服务端决定，没有别的办法
把「刚写的」和「很久以前的」区分开。

三个配置文件的区别：`archiver.json` 正常路径（retention 5 年）；
`archiver-purge.json` retention 1 秒（让刚归档的对象立刻过期，验 `EXPIRED`）；
`archiver-gc.json` 只开 GC、`orphan_grace` 1 秒。

## 业务消费组契约（`./bin/e2e -audit`）

验证「业务方起一个独立消费组就能拿到消息流」——统计、计费、审计、搜索索引
都靠这条契约接入,不在投递路径上挂函数 hook。

```bash
./bin/e2e -audit          # 需要 core + gateway（或完整形态 B），先 reset.sh
```

它用 `bizevent` 起一个只读消费组（`linkx-biz-e2e-audit`），然后发三条单聊,
断言四件事:

1. 消费组能和骨架共存 —— 组名带前缀,不会和 pusher/store 抢分区
2. 用户消息能收到,`kind` 可区分事件与内容
3. `body` 是原始 Content 字节,业务方能自己解
4. **业务方消费的同时推送照常** —— 这是第 1 条的直接证据

**必须用 `FromStart`**,所以前提是干净的 topic:残留的旧消息会让「收到 3 条」
的断言失去意义（多一条就报「先跑 reset.sh」）。

反向验证过:把 `bizevent.GroupName` 改成返回 `linkx-pusher`,业务消费组会
收到 **0 条** —— 分区全被 pusher 拿走。撞组不会报错,只会静默少数据,这就是
前缀存在的理由。

## 撤回套件（`./bin/e2e -revoke`）

验「热区撤回」的完整链路:帧 → ingress 判定 → 定序 → 落库 → 推送 → 历史。

```bash
./bin/e2e -revoke         # 需要 core + gateway(或完整形态 B),先 reset.sh
```

9 条断言:

1. **发完立刻撤回**成功 —— 这条跑在「ack 只表示已定序、落库是另一个消费者」
   的窗口里,是 `RevokeRules` 那段等待存在的唯一理由
2. 推送带 `kind="revoke"`,body 是 `Revoke{target_seq, target_sender}`,
   `target_sender` 由服务端填
3. 对端也收到 —— 撤回走同一条扇出路径,没有「只有发送者能看见撤回」
4. 撤回别人的消息 → `REVOKE_DENIED`
5. 同 `cmid` 重发 → 拿回同一个 seq(撤回也占 seq,也必须幂等)
6. 撤回一个不存在的 seq → `TIMEOUT`(可重试),**不是**业务拒绝
7. **原文原样保留**:没被删、没被清空、`kind` 还是空
8. 历史里撤回记录指向原文(`kind=revoke`)
9. 超过窗口 → `REVOKE_EXPIRED`

第 7 条是这一期的核心断言:撤回是**追加**一条记录,不是改写原行。改写在热区
能做,归档之后做不到,而「不改写又返回原文」就是数据泄露。

**两个配置细节**:

- `ingress.json` / `core.json` 的 `revoke_window` 是 **5s**(生产默认 2 分钟)。
  第 9 条靠真等,不能等两分钟。所以这两个文件里的窗口值不代表产品决定。
- 套件**不可重跑**:第 1 步用的是固定 `cmid`,重跑会命中去重拿到上一轮的 seq,
  而那条消息早就超出 5s 窗口。要重跑先 `reset.sh`。

反向验证:把 `RevokeRules` 的归属判定短路(`if false && m.Sender != ...`),
第 4 条立刻变红;其余断言照常通过 —— 说明它真的在测归属,不是在测别的东西。

## 后台撤回与权限边界（`./bin/e2e -admin`）

验「只有管理后台能撤回别人的消息」这条边界,以及撤回后的语义。

```bash
./bin/e2e -admin           # 需要 core + gateway(或完整形态 B),先 reset.sh
```

10 条断言,分两半:

**权限**(少了这半,「能撤」本身没有意义 —— 任何人能撤等于没有人能撤)

- 管理端令牌 → `AdminRevoke` 成功
- 网关令牌 → 同一条 RPC `PermissionDenied`(白名单)
- 管理端令牌 → `Send` 也 `PermissionDenied`(白名单是双向的)
- 不带令牌 → `Unauthenticated`

**语义**

- 被处理方与群内其他人都收到 `kind=revoke`、`mode=MODERATION` 的推送
- `reason` / `case_ref` 原样进流(审计靠消费 `kafka-seq`,不靠额外的表)
- 记录的 `sender` 是操作人(9001),原发送者在 `target_sender`
- 原文仍在流里,多出来的是一条移除记录(与 `-revoke` 同一条不变式)
- 同 `cmid` 重发命中幂等(后台的重试不该留两条移除记录)
- 不在热区的目标 → `NOT_FOUND`(业务拒绝,不是超时)

**令牌在配置里**:`core.json` / `ingress.json` 的 `auth.callers`(gateway / admin /
e2e),`gateway.json` / `pusher.json` 的 `auth.self`。改一处必须同时改另一边,
否则表现是 `Unauthenticated` —— 那是刻意的:它不会静默降级成「不鉴权」。

反向验证过:把 `core.json` 里 gateway 的 allow 列表加上 `AdminRevoke` 并给
它 `"admin": true`,第 2 条立刻变红(返回 OK)。说明那条断言真的在测权限,
不是在测别的什么。

## 服务端身份写入（`./bin/e2e -service`）

验 P5:bot 发消息、通话服务写通话记录。两者共用 `SendAsService`,所以真正要验的
是**授权模型**而不是两条 RPC。

```bash
./bin/e2e -service         # 需要 core + gateway(或完整形态 B),先 reset.sh
```

11 条断言:

**正向**

- bot(uid 1003)以自己身份发 text → 群里真人收到推送,`sender` 是 1003
- 通话服务以 alice(1001)身份写 `Content.call` → 对端收到 `call_id` / 时长 / 参与者
- 同 `call_id` 重发命中幂等(通话服务写库失败后重发是常态,不是异常)
- 单聊也能写(会话由 `conv_id` 推出,不查 `conv_member`,是另一条校验分支)

**权限边界**(只验正向的话,把白名单配成 `*` 也能全绿)

- bot 把 `as_uid` 填成 1001 → `PermissionDenied`(绑定的 uid 不可改)
- 通话服务写 `text` → `PermissionDenied`(内容白名单)
- 网关令牌调 `SendAsService` → `PermissionDenied`(白名单按方法授)
- bot 往自己不在的群发 → `NOT_IN_GROUP`(与普通成员同一套校验)

**两个不能混的配置**

- bot:`uid` 绑死 + `content: ["*"]` —— 只能以自己发言
- 通话服务:`uid` 不配 + `content: ["call"]` —— 能以任意 uid 写,但只能写通话记录
- 「`uid` 不配 + `content: ["*"]`」是**启动错误**,不是运行时拒绝:那等于「持有
  这把令牌就能冒充任何人」,而它的配置看起来完全正常。

反向验证过:把 `SendAsService` 里的 `uid` 绑定判定与内容白名单判定同时短路,
第 7、8 条立刻变红,其余照常通过。

## 已读位置与未读数（`./bin/e2e -read`）

验 P6:已读位置是**一个单调前进的指针**,不是消息。

```bash
./bin/e2e -read            # 需要 core + gateway(或完整形态 B),先 reset.sh
```

13 条断言:

**指针本身**

- 上报已读 → 落库位置与上报一致
- 会话里其他人查得到这个位置(`GetReads`)
- **上报旧值不倒退**(多端并发时后到的旧值不能把位置拉回去)
- **`conv_seq` 还没追上时上报不丢** —— 这条是回归测试,见下

**未读数**

- 会话列表:`last_seq` / `last_read_seq` / `unread` 三个数一致
- 新消息后未读 +1
- 空 `uids` 查自己(换设备同步的用法)

**权限**

- 非成员不能上报已读(`FORBIDDEN`)—— 否则任何人都能清掉别人的红点
- 非成员不能查别人的已读 —— 否则可以枚举任意会话的成员活跃度

**单聊**:单聊没有 `conv_member` 行,权限走 `ParsePair`,是另一条分支。

### 第 4 条为什么要存在

最初的实现把上报值 clamp 到 `conv_seq.last_seq`,理由是"不许预支未来的消息"。
但 `conv_seq` 是定序器的**周期快照**(默认 4 秒),不是每条消息同步落库 ——
刚发完就上报,`conv_seq` 里还是 0,位置被归零且**不会自己恢复**。

e2e 用一个新建的群复现它:发一条,立刻上报。这一步在修好之前必红。

### 会话列表的 4 秒窗口

`ListDialogs` 的 `last_seq` 来自 `conv_seq`,最多落后 4 秒 —— 刚发的消息在
列表里还不计入未读。这不是 bug:每条消息同步 upsert `conv_seq` 会把定序器的
吞吐砍一半,而它服务的是"会话列表里的一个数字"。

所以断言第 6、7 条用 `waitDialog` 轮询(最多 8 秒),验的是**最终一致**。
客户端不受影响:收到推送时自己 +1,本地增量覆盖了那几秒。

## 一个必须知道的时序

`SendAck` 返回只代表**定序完成**,落库是另一个消费者(store)的事,推送又是
第三个(pusher)。三者并行读同一个 kafka-seq,所以:

> 客户端收到推送时,那条消息不一定已经出现在历史里。

这不是 bug,是这条链路的固有性质。`e2e` 里拉历史前会轮询等落库追平
(`historyUntil`),真实客户端也必须能容忍这一点 —— 补缺口时拉一次就断定
「没漏」是错的。
