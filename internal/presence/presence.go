// Package presence 维护「谁在线、在哪几个网关」的全局视图。
//
// 存储用 Redis hash,一个用户一个 key,一条连接一个 field:
//
//	online:<uid>                      hash
//	  <sid>  →  <gateway 地址>         一个 field 一条连接,各自有 TTL
//
// field 用会话 ID 而不是设备号:同一用户多端多连接时,每个 field 精确对应一条
// 连接,注销时只删自己那一条,不会误删同一设备上重连出来的新会话。也避免了
// 「读-改-写整个 hash」这种在有并发注销时会互相覆盖的做法。
//
// TTL 是崩溃兜底,不是刷新机制:连接正常关闭时由 OnClose 显式删除,TTL 只在
// 网关进程被 kill、来不及注销时生效。所以 TTL 可以设得比较长(默认 90s),
// 续期开销也就低(30s 一次)。
//
// # 为什么依赖的是 rueidis.CommandClient 而不是完整客户端
//
// 只要 B / Do / DoMulti 三个方法。presence 不需要订阅、不需要 Dedicated
// 连接、不需要客户端缓存;窄接口让测试可以塞 rueidis 的 mock,也避免把
// 「哪家的 Redis 客户端」这件事扩散到调用方。
//
// # 为什么用 rueidis
//
// 一套 API 同时支持单机、Sentinel 和 Cluster(go-redis 要区分 *Client 和
// *ClusterClient 两种类型,配置换拓扑时得改代码)。另外 DoMulti 把「一起发、
// 一起收」写进了类型系统里 —— 不是靠调用方记得去 Exec 一个 pipeline 对象。
package presence

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/rueidis"
)

// defaultOpTimeout 是单次 Redis 操作的默认时限。
//
// 它同时是认证路径上为在线状态付出的最大延迟 —— Redis 抖动不该让用户连不上来。
const defaultOpTimeout = 300 * time.Millisecond

// ErrFieldTTLUnsupported 表示 Redis 不支持 hash field 级过期(需要 >= 7.4)。
//
// 它与「连不上 Redis」是两回事:后者是暂时故障,恢复后一切正常;前者是能力
// 缺失,重试多少次都不会变好。调用方要区别对待 —— 前者继续启动(降级成
// 没有在线状态),后者直接失败,免得留下一个永远不工作的推送路由。
var ErrFieldTTLUnsupported = errors.New("presence: hash field TTL is not supported (requires Redis >= 7.4)")

// Config 是 Registry 的依赖。
type Config struct {
	// Client 用 rueidis 的窄接口 CommandClient(只有 B / Do / DoMulti),
	// 而不是完整 Client:presence 不需要订阅、Dedicated、客户端缓存。
	// 窄接口也让测试可以塞 mock。
	Client rueidis.CommandClient
	// Gateway 是本网关对外可达的地址。推送方拿到它之后据此转发 ——
	// 也就是说这个值必须是别的进程能连上的地址,不能是 127.0.0.1。
	Gateway string
	// TTL 是单条连接在 Redis 里的存活时间,默认 90s。
	// 它决定「网关进程崩溃后,该网关的连接还会被推送方认为是活的」多久。
	TTL time.Duration
	// Refresh 是续期间隔,默认 TTL/3。留两次失败的机会。
	Refresh time.Duration
	// OpTimeout 是单次 Redis 操作的时限,默认 300ms。
	// 它同时是认证路径上为在线状态付出的最大延迟 —— Redis 抖动不该让
	// 用户连不上来。
	OpTimeout time.Duration
	// KeyPrefix 默认 "online:"。
	KeyPrefix string
	Logger    *slog.Logger
}

// Reader 是在线状态的只读端:给定 uid,查出它在哪些网关上。
//
// 与 Registry 分开,因为读端和写端的依赖不同:写端(网关)要维护本地账本、
// 周期续期、知道自己的地址;读端(pusher)只需要查。合成一个类型的话,
// pusher 会被迫填一个它根本没有的「本网关地址」。
//
// Registry 内嵌了它,网关侧的 reg.Lookup(...) 用法不变。
type Reader struct {
	rdb       rueidis.CommandClient
	opTimeout time.Duration
	prefix    string
}

// NewLookup 构造只读端。keyPrefix 为空时用 "online:"。
func NewReader(rdb rueidis.CommandClient, keyPrefix string) (*Reader, error) {
	if rdb == nil {
		return nil, errors.New("presence: redis client is required")
	}
	if keyPrefix == "" {
		keyPrefix = "online:"
	}
	return &Reader{rdb: rdb, opTimeout: defaultOpTimeout, prefix: keyPrefix}, nil
}

// Registry 是进程内的在线状态客户端。
//
// 它同时维护一份本地账本(local):本进程注册过哪些 (uid, sid)。账本的存在
// 是为了两件事 —— 周期续期,以及 Redis 抖动时注册失败后的自动补写。
// 账本里的条目消失只有一条路径:对应的连接关闭并调用了 Unregister。
type Registry struct {
	*Reader

	gw      string
	ttl     time.Duration
	ttlSec  int64 // TTL 的秒数,HEXPIRE 只认整数秒
	refresh time.Duration
	log     *slog.Logger

	mu    sync.Mutex
	local map[sessKey]struct{}

	// 注销队列:批量删 field,见 flushDeletes。
	delMu      sync.Mutex
	pendingDel map[int64][]string
}

type sessKey struct {
	uid int64
	sid string
}

func New(cfg Config) (*Registry, error) {
	if cfg.Client == nil {
		return nil, errors.New("presence: redis client is required")
	}
	if cfg.Gateway == "" {
		return nil, errors.New("presence: gateway address is required")
	}
	if cfg.TTL <= 0 {
		cfg.TTL = 90 * time.Second
	}
	if cfg.Refresh <= 0 {
		cfg.Refresh = cfg.TTL / 3
	}
	if cfg.Refresh >= cfg.TTL {
		return nil, fmt.Errorf("presence: refresh (%v) must be shorter than ttl (%v)", cfg.Refresh, cfg.TTL)
	}
	// HEXPIRE 的精度是秒。小于 1s 的 TTL 会被截断成 0,那会让 field 立刻过期 ——
	// 与其静默截断,不如在构造时拒绝。
	if cfg.TTL < time.Second {
		return nil, fmt.Errorf("presence: ttl (%v) must be at least 1s (HEXPIRE is second-granular)", cfg.TTL)
	}
	if cfg.OpTimeout <= 0 {
		cfg.OpTimeout = defaultOpTimeout
	}
	if cfg.KeyPrefix == "" {
		cfg.KeyPrefix = "online:"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &Registry{
		Reader: &Reader{
			rdb:       cfg.Client,
			opTimeout: cfg.OpTimeout,
			prefix:    cfg.KeyPrefix,
		},
		gw:         cfg.Gateway,
		ttl:        cfg.TTL,
		ttlSec:     int64(cfg.TTL / time.Second),
		refresh:    cfg.Refresh,
		log:        cfg.Logger,
		local:      make(map[sessKey]struct{}),
		pendingDel: make(map[int64][]string),
	}, nil
}

// Check 验证 Redis 可用且支持 hash field 级过期。
//
// 用探针而不是 INFO 解析版本号:验证的是能力本身。托管 Redis 有改版本号
// 字符串的,也有禁用 INFO 的,但 HEXPIRE 能不能用这件事只有试了才知道。
//
// 返回 ErrFieldTTLUnsupported 时调用方应当直接失败;其他错误(连不上、超时)
// 可以只记日志继续 —— 那是暂时故障,Registry 的每次操作都会重新尝试。
func (r *Registry) Check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	key := "linkx:presence:probe:" + strconv.FormatInt(time.Now().UnixNano(), 36)
	if err := r.rdb.Do(ctx, r.rdb.B().Hset().Key(key).FieldValue().FieldValue("f", "1").Build()).Error(); err != nil {
		return fmt.Errorf("presence: redis probe failed: %w", err)
	}
	defer func() {
		dctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = r.rdb.Do(dctx, r.rdb.B().Del().Key(key).Build()).Error()
	}()

	ttls, err := r.rdb.Do(ctx,
		r.rdb.B().Hexpire().Key(key).Seconds(10).Fields().Numfields(1).Field("f").Build(),
	).AsIntSlice()
	if err != nil {
		// 只有「服务端不认识 HEXPIRE」才是版本问题(Redis < 7.4);
		// 超时/ACL/连接错误是暂时故障,重试能好。原实现把所有错误都判成
		// 版本不支持 —— 权限配错时网关会以「Redis 版本太老」为由拒绝启动,
		// 把排查引到完全错误的方向。
		if isUnknownCommand(err) {
			return fmt.Errorf("%w: %v", ErrFieldTTLUnsupported, err)
		}
		return fmt.Errorf("presence: redis probe failed: %w", err)
	}
	if len(ttls) != 1 {
		return fmt.Errorf("presence: HEXPIRE returned %v, retry", ttls)
	}
	if ttls[0] < 0 {
		// -2 = field 不存在(探针 key 被并发清理),-1 = 没设过期(不该发生)。
		// 都不是「版本不支持」:重试一次通常就好。
		return fmt.Errorf("presence: HEXPIRE returned %d (field missing?), retry", ttls[0])
	}
	return nil
}

// isUnknownCommand 判断 Redis 错误是否为「不认识这个命令」。
// 只有这一种错误能推出「版本不支持」;其他错误都按暂时故障处理。
func isUnknownCommand(err error) bool {
	return err != nil && strings.Contains(strings.ToLower(err.Error()), "unknown command")
}

// Register 把一条连接登记为在线。
//
// 失败不返回给认证路径做决策 —— 调用方应当只记日志,让连接继续。理由:在线
// 状态是推送路由的索引,不是访问控制;Redis 抖动时把用户挡在门外,比「推送
// 找不到他、但消息仍然通过 seq 落库」严重得多。失败的条目留在本地账本里,
// 由续期循环补写。
func (r *Registry) Register(ctx context.Context, uid int64, sid string) error {
	if uid <= 0 || sid == "" {
		return errors.New("presence: uid and sid are required")
	}
	r.track(uid, sid)

	ctx, cancel := context.WithTimeout(ctx, r.opTimeout)
	defer cancel()

	// HSET 与 HEXPIRE 必须原子:DoMulti 只是同批发送,不是事务 ——
	// 连接在「HSET 已执行、HEXPIRE 未执行」之间断开,会留下一个没有 TTL
	// 的 field。本地账本随进程消失后没人再补,这个 field 永久在线,
	// 推送会一直打向一个不存在的连接。Lua 脚本在服务端原子执行两条命令。
	key := r.key(uid)
	err := r.rdb.Do(ctx, r.rdb.B().Eval().
		Script(registerScript).
		Numkeys(1).
		Key(key).
		Arg(sid, r.gw, strconv.FormatInt(r.ttlSec, 10)).
		Build()).Error()
	if err != nil {
		return fmt.Errorf("presence: register uid %d sid %s: %w", uid, sid, err)
	}
	return nil
}

// registerScript 原子写 field 与 field 级 TTL(Redis >= 7.4 的 HEXPIRE)。
const registerScript = `
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return redis.call('HEXPIRE', KEYS[1], ARGV[3], 'FIELDS', 1, ARGV[1])
`

// Unregister 注销一条连接。幂等:field 不存在也算成功。
//
// 失败只打日志。TTL 会兜底删除,而本地账本里的条目必须立刻删掉 ——
// 否则续期循环会不断把一条已经关掉的连接续成「活着」。
func (r *Registry) Unregister(ctx context.Context, uid int64, sid string) error {
	r.untrack(uid, sid)
	// 删除入队,由 Run 的 tick 批量执行:断连风暴/关停时每条连接一个同步
	// HDEL 是 N 次往返,而删除失败有 TTL 兜底 —— 不值得为它阻塞 OnClose。
	// 进程在 flush 前退出时这些 field 会留到 TTL 过期,那是可接受的兜底。
	r.delMu.Lock()
	r.pendingDel[uid] = append(r.pendingDel[uid], sid)
	r.delMu.Unlock()
	return nil
}

// FlushDeletes 立刻刷一次待注销队列。
//
// 给测试与「关停前手动收尾」用:正常情况下由 Run 的 tick 自动刷。
func (r *Registry) FlushDeletes(ctx context.Context) { r.flushDeletes(ctx) }

// flushDeletes 批量删除待注销的 field:每个 uid 一次 HDEL(多个 field)。
//
// 失败只打日志:TTL 会兜底。但失败持续说明 Redis 有问题,日志有信号价值。
func (r *Registry) flushDeletes(ctx context.Context) {
	r.delMu.Lock()
	batch := r.pendingDel
	r.pendingDel = make(map[int64][]string)
	r.delMu.Unlock()
	if len(batch) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, r.opTimeout*3)
	defer cancel()
	for uid, sids := range batch {
		if err := r.rdb.Do(ctx, r.rdb.B().Hdel().Key(r.key(uid)).Field(sids...).Build()).Error(); err != nil {
			r.log.Warn("presence unregister batch failed; TTL will clean it",
				"uid", uid, "fields", len(sids), "err", err)
		}
	}
}

// Lookup 返回该用户当前所在的网关地址(去重)。
//
// 去重是必要的:一个用户在同一网关上有三个连接时,推送方只该向那个网关发
// 一次请求,由网关内部按 session 扇出。返回结果里没有设备信息 —— 设备过滤
// 在网关侧做,推送请求携带目标设备即可。
func (r *Reader) Lookup(ctx context.Context, uid int64) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opTimeout)
	defer cancel()

	// key 不存在时 HVALS 返回空数组,不是错误 —— 这正是「用户不在线」的表示。
	vals, err := r.rdb.Do(ctx, r.rdb.B().Hvals().Key(r.key(uid)).Build()).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("presence: lookup uid %d: %w", uid, err)
	}
	return dedupe(vals), nil
}

// Lookups 批量查一批用户所在的网关,返回的 map 只包含在线的 uid。
//
// 一次 DoMulti 把 N 个 HVALS 一起发出、一起收回:收件人动辄几百上千,
// 逐个 Lookup 就是几百次往返,而那笔开销与其说花在 Redis 上,不如说花在
// 网络往返的固定成本上。
//
// 不复用 Lookup 的 OpTimeout 预算:那个 300ms 是「认证路径上为在线状态
// 付出的最大延迟」,而批量查询不在认证路径上,规模由调用方决定 —— 超时
// 也就该由调用方的 ctx 决定。
//
// 中途任何一个 key 出错都返回错误:HVALS 对不存在的 key 返回空数组而不是
// 错误,所以真出错只可能是连接/超时,那是整批的问题,不是某个 uid 的问题。
func (r *Reader) Lookups(ctx context.Context, uids []int64) (map[int64][]string, error) {
	if len(uids) == 0 {
		return nil, nil
	}
	cmds := make([]rueidis.Completed, len(uids))
	for i, uid := range uids {
		cmds[i] = r.rdb.B().Hvals().Key(r.key(uid)).Build()
	}

	out := make(map[int64][]string, len(uids))
	for i, res := range r.rdb.DoMulti(ctx, cmds...) {
		vals, err := res.AsStrSlice()
		if err != nil {
			return nil, fmt.Errorf("presence: lookup uid %d: %w", uids[i], err)
		}
		if len(vals) > 0 {
			out[uids[i]] = dedupe(vals)
		}
	}
	return out, nil
}

// dedupe 去掉重复的网关地址,原地复用入参的底层数组。
func dedupe(vals []string) []string {
	if len(vals) <= 1 {
		return vals
	}
	seen := make(map[string]struct{}, len(vals))
	out := vals[:0]
	for _, v := range vals {
		if _, ok := seen[v]; ok {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out
}

// Run 周期续期,阻塞到 ctx 取消。
//
// 退出前不做最后一次续期:能走到这里说明网关正在关闭,连接会逐个
// OnClose → Unregister。此时再续一遍只会让它们多活 TTL 那么久。
func (r *Registry) Run(ctx context.Context) error {
	t := time.NewTicker(r.refresh)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			// 退出前把待删除的 field 刷掉一次:关停时 OnClose 会集中注销,
			// 留着它们多活一个 TTL 没有必要。失败也无所谓(TTL 兜底)。
			r.flushDeletes(context.Background())
			return nil
		case <-t.C:
			r.flushDeletes(ctx)
			r.refreshAll(ctx)
		}
	}
}

// refreshBatchSize 是一轮 DoMulti 里最多放多少个 uid 的 HEXPIRE。
//
// 批量只减少往返次数:命令数不变(一个 uid 一个 key),Redis 仍是单线程执行。
// 500 是"往返次数"与"单次响应体大小"之间的折中 —— 10 万在线连接约 200 个
// 往返,而不是 10 万次串行 RTT。
const refreshBatchSize = 500

// RefreshOnce 立刻续一轮期,返回处理的用户数(不受时间预算限制)。
//
// 给测试和运维用:排查「为什么推送找不到人」时想立刻确认续期路径是否正常,
// 不必等下一个 tick。
func (r *Registry) RefreshOnce(ctx context.Context) int {
	return r.refreshRound(ctx, false)
}

// refreshAll 是定时路径:受 refresh 时间预算约束。
func (r *Registry) refreshAll(ctx context.Context) { r.refreshRound(ctx, true) }

// refreshRound 续一轮期(方法名避开 refresh 字段,那是续期间隔)。
//
// 按批 DoMulti,而不是逐 uid 一次:后者把「往返次数 × RTT」串成一条链,
// 10 万连接在 30s 预算内可能跑不完。跑不完的后果不是"慢一点",而是随机
// 一部分 field 在 TTL(90s)内始终没被续到 → 过期 → pusher 认为离线 →
// 推送静默流失。所以批量在这里属于正确性,不只是优化。
//
// budgeted=false 时忽略预算(RefreshOnce),true 时超过 refresh 就停,
// 剩下的留给下一轮。
func (r *Registry) refreshRound(ctx context.Context, budgeted bool) int {
	groups := r.snapshot()
	if len(groups) == 0 {
		return 0
	}
	uids := make([]int64, 0, len(groups))
	for uid := range groups {
		uids = append(uids, uid)
	}

	var deadline time.Time
	if budgeted {
		// 一轮续期最多花 refresh 的时长,否则 Redis 慢起来会和下一轮叠在一起。
		deadline = time.Now().Add(r.refresh)
	}

	processed, failed, deferred := 0, 0, 0
	for start := 0; start < len(uids); start += refreshBatchSize {
		if budgeted && time.Now().After(deadline) {
			deferred = len(uids) - start
			break
		}
		end := min(start+refreshBatchSize, len(uids))
		ok, bad := r.refreshBatch(ctx, uids[start:end], groups)
		processed += ok
		failed += bad
	}

	if failed > 0 || deferred > 0 {
		r.log.Warn("presence refresh completed",
			"processed", processed, "failed", failed, "deferred", deferred, "total", len(groups))
	}
	return processed
}

// refreshBatch 续一批 uid 的全部 field,返回成功/失败的 uid 数。
//
// 一次 HEXPIRE 同时做两件事:把 TTL 推后,以及修掉「有 field 但没有 TTL」的
// 条目 —— 因为 HEXPIRE 是给传入的每个 field 设 TTL,不关心它原来有没有。
// 所以那种「HSET 成功、HEXPIRE 没执行」的中间态在下一次续期就自动消失了。
//
// 只剩一种情况 HEXPIRE 修不了:返回 -2 表示 field 或 key 根本不存在
// (Redis 重启、被驱逐、进程在 HSET 之前就死了)。这些交给 rewriteMissing。
func (r *Registry) refreshBatch(ctx context.Context, uids []int64, groups map[int64][]string) (ok, failed int) {
	bctx, cancel := context.WithTimeout(ctx, r.opTimeout)
	defer cancel()

	cmds := make([]rueidis.Completed, len(uids))
	for i, uid := range uids {
		sids := groups[uid]
		cmds[i] = r.rdb.B().Hexpire().Key(r.key(uid)).Seconds(r.ttlSec).
			Fields().Numfields(int64(len(sids))).Field(sids...).Build()
	}

	var missing map[int64][]string
	for i, res := range r.rdb.DoMulti(bctx, cmds...) {
		uid := uids[i]
		ttls, err := res.AsIntSlice()
		if err != nil {
			failed++
			if failed <= 3 { // 同因错误刷屏没有意义,抽样打
				r.log.Warn("presence refresh failed", "uid", uid, "err", err)
			}
			continue
		}
		if len(ttls) != len(groups[uid]) {
			failed++
			if failed <= 3 {
				r.log.Warn("presence refresh returned wrong field count",
					"uid", uid, "got", len(ttls), "want", len(groups[uid]))
			}
			continue
		}
		for j, ttl := range ttls {
			if ttl == -2 {
				if missing == nil {
					missing = make(map[int64][]string, 1)
				}
				missing[uid] = append(missing[uid], groups[uid][j])
			}
		}
		ok++
	}

	if len(missing) > 0 {
		if err := r.rewriteMissing(ctx, missing); err != nil {
			failed += len(missing)
			r.log.Warn("presence rewrite missing fields failed", "uids", len(missing), "err", err)
		}
	}
	return ok, failed
}

// rewriteMissing 把 HEXPIRE 报 -2 的 field 连值一起补写。
//
// 补写前必须复查本地账本:groups 是"一轮开始时"的快照,可能已经过期 ——
// 在快照与补写之间,连接可能已经关闭并 Unregister(删了 field 与账本)。
// 不看账本就补写会把一条已注销的连接重新写回 Redis(幽灵在线,最长 TTL
// 后才消失),让 pusher 往一个已经没有会话的网关反复发 RPC、Offline 虚高。
func (r *Registry) rewriteMissing(ctx context.Context, missing map[int64][]string) error {
	wctx, cancel := context.WithTimeout(ctx, r.opTimeout)
	defer cancel()

	var cmds []rueidis.Completed
	rewritten := 0
	for uid, sids := range missing {
		live := make([]string, 0, len(sids))
		for _, sid := range sids {
			if r.stillTracked(uid, sid) {
				live = append(live, sid)
			}
		}
		if len(live) == 0 {
			continue
		}
		key := r.key(uid)
		for _, sid := range live {
			cmds = append(cmds, r.rdb.B().Hset().Key(key).FieldValue().FieldValue(sid, r.gw).Build())
		}
		cmds = append(cmds, r.rdb.B().Hexpire().Key(key).Seconds(r.ttlSec).
			Fields().Numfields(int64(len(live))).Field(live...).Build())
		rewritten += len(live)
	}
	if len(cmds) == 0 {
		return nil
	}
	for _, res := range r.rdb.DoMulti(wctx, cmds...) {
		if err := res.Error(); err != nil {
			return fmt.Errorf("presence: rewrite %d missing fields: %w", rewritten, err)
		}
	}
	r.log.Info("presence rewrote missing fields", "fields", rewritten)
	return nil
}

func (r *Reader) key(uid int64) string {
	return r.prefix + strconv.FormatInt(uid, 10)
}

func (r *Registry) track(uid int64, sid string) {
	r.mu.Lock()
	r.local[sessKey{uid: uid, sid: sid}] = struct{}{}
	r.mu.Unlock()
}

func (r *Registry) untrack(uid int64, sid string) {
	r.mu.Lock()
	delete(r.local, sessKey{uid: uid, sid: sid})
	r.mu.Unlock()
}

// stillTracked 表示这条连接是否还在本地账本里。
//
// 续期的补写路径用它复查快照是否已过期:账本里没有的 (uid,sid) 说明连接
// 已经关闭并注销过,绝不能把它重新写回 Redis。
func (r *Registry) stillTracked(uid int64, sid string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.local[sessKey{uid: uid, sid: sid}]
	return ok
}

// snapshot 把本地账本按 uid 归组。返回的是副本,续期时不持锁 ——
// 否则一次 Redis 往返(最长 OpTimeout)会把所有新连接的 Register 挡住。
func (r *Registry) snapshot() map[int64][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.local) == 0 {
		return nil
	}
	out := make(map[int64][]string, len(r.local))
	for k := range r.local {
		out[k.uid] = append(out[k.uid], k.sid)
	}
	return out
}
