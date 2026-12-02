// Package authclient 把独立认证服务的 Verify 包成 authcontract.Authenticator。
//
// linkx 不签发、不续期、不吊销 token —— 那三件事归认证服务。网关只做一次
// 转换:token → uid。但这条路径在**每一次客户端连接**上都会走,所以本包
// 的三件事都不是优化而是必需:
//
//  1. 缓存:客户端重连风暴时(TCP 断开立刻重连、切网、App 前后台切换),
//     同一个 token 会在几秒内来好几次。每次回源等于把认证服务按连接速率打。
//  2. 单飞:同一毫秒内同一个 token 的并发认证只打一次上游。缓存挡不住
//     这一层——它们同时 miss。
//  3. 限流:无效 token 不能免费穿透。攻击者用随机串刷的时候,每次都是
//     cache miss,没有并发上限就等于把认证服务交给他打。
//
// 三者各自解决不同的问题,少一个都会在生产上以「认证服务被打挂」的形式出现。
package authclient

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/authcontract"
	authv1 "github.com/plsenp/linkx/proto/linkx/auth/v1"
)

// Config 是本包的调优项。零值取下面 setDefaults 里的默认值。
type Config struct {
	// Timeout 是单次上游调用的上限,默认 500ms。
	//
	// 它比网关的 AuthTimeout(10s)小一个数量级:认证失败要尽快让客户端
	// 换 token 重试,而不是把连接挂在半开状态等十秒。
	Timeout time.Duration

	// CacheTTL 是缓存的新鲜期,默认 60s。它同时是**吊销的生效延迟上限**:
	// 认证服务吊销一个 token 后,网关最多还会放行这么久。
	//
	// 不用更长:正常用户不会在 60s 内重复用同一个 token 建连(除了重连
	// 风暴),所以更长的 TTL 换不来命中率,只换来更长的吊销盲区。
	CacheTTL time.Duration

	// StaleTTL 是新鲜期过后仍可作兜底的时长,默认等于 CacheTTL。
	//
	// 只在**上游调用失败**时使用,正常路径永远用不到。它买的是「认证服务
	// 滚动发布 30 秒,用户不该因此全部掉线」。
	// 代价:最坏吊销延迟 = CacheTTL + StaleTTL。
	StaleTTL time.Duration

	// CacheSize 是 LRU 容量,默认 10 万。每条 entry 约 100 字节,
	// 打满约 10MB —— 与「一台网关承载十万连接」量级对齐。
	CacheSize int

	// NegativeTTL 是「确定性拒绝」的负缓存时长,默认 5s。
	//
	// 只缓存 isRejection 判定的答案(Unauthenticated/PermissionDenied/
	// InvalidArgument):这类 token 不会被上游「改判」为有效,缓存是安全的。
	// 它挡的是重连风暴里同一个坏 token 反复打上游;5s 足够短,即使上游
	// 临时误判也只影响 5 秒。
	NegativeTTL time.Duration

	// BreakerThreshold 是熔断阈值:连续多少次暂时性失败后进入冷却,默认 5。
	// BreakerCooldown 是冷却时长,默认 2s。
	//
	// 上游挂起(不是拒连)时每次 stale 命中都要等满 Timeout;没有熔断时
	// 重连风暴会把认证吞吐钉在「并发数 / Timeout」。冷却期内直接走 stale,
	// 不再逐次等上游。
	BreakerThreshold int
	BreakerCooldown  time.Duration

	// MaxInflight 是同时进行的上游调用上限,默认 256。超出时等待,
	// 等待受调用方 ctx 约束。
	MaxInflight int

	Logger *slog.Logger
}

func (c *Config) setDefaults() {
	if c.Timeout <= 0 {
		c.Timeout = 500 * time.Millisecond
	}
	if c.CacheTTL <= 0 {
		c.CacheTTL = 60 * time.Second
	}
	if c.StaleTTL <= 0 {
		c.StaleTTL = c.CacheTTL
	}
	if c.CacheSize <= 0 {
		c.CacheSize = 100_000
	}
	if c.MaxInflight <= 0 {
		c.MaxInflight = 256
	}
	if c.NegativeTTL <= 0 {
		c.NegativeTTL = 5 * time.Second
	}
	if c.BreakerThreshold <= 0 {
		c.BreakerThreshold = 5
	}
	if c.BreakerCooldown <= 0 {
		c.BreakerCooldown = 2 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Client 实现 authcontract.Authenticator。
type Client struct {
	conn *grpc.ClientConn
	svc  authv1.AuthServiceClient
	cfg  Config
	log  *slog.Logger

	// 缓存 key 是 token 的 SHA-256,不是原文:token 是长期凭据,
	// 内存 dump 或 core dump 里出现明文 token 等于泄露一批账号。
	//
	// 注意 key **不含 device**。device 是客户端自报的,把它放进 key 就等于
	// 让攻击者用「同一个 token + 随机 device」无限穿透缓存打上游。
	// device 只在上游调用时作为提示传下去(proto 注释里写死了它不能作为
	// 授权依据)。
	mu    sync.Mutex
	lru   *list.List // 前端 = 最近使用
	cache map[[32]byte]*entry

	sf  singleflight.Group
	sem chan struct{}

	hits     atomic.Int64
	misses   atomic.Int64
	stales   atomic.Int64
	upstream atomic.Int64
	rejected atomic.Int64
	// negative 是负缓存命中数;breakerFailures/breakerUntil 实现熔断。
	negative        atomic.Int64
	breakerFailures atomic.Int64
	breakerUntil    atomic.Int64 // unixnano;0 = 关闭
}

type entry struct {
	key   [32]byte
	uid   int64
	fresh time.Time // 之后要回源
	stale time.Time // 之后彻底不可用
	elem  *list.Element
}

// Dial 建立到认证服务的连接。
//
// 与 ingressclient.Dial 同一套约定:明文在前、调用方的选项在后覆盖,
// 这样传了鉴权拦截器也不会丢掉传输凭证。
func Dial(addr string, cfg Config, opts ...grpc.DialOption) (*Client, error) {
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	opts = append(opts, app.DialOptions()...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("authclient: dial %s: %w", addr, err)
	}
	c, err := New(conn, cfg)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// New 用已有连接构造 Client。测试注入 bufconn 时走这里。
func New(conn *grpc.ClientConn, cfg Config) (*Client, error) {
	if conn == nil {
		return nil, errors.New("authclient: conn 不能为空")
	}
	cfg.setDefaults()
	return &Client{
		conn:  conn,
		svc:   authv1.NewAuthServiceClient(conn),
		cfg:   cfg,
		log:   cfg.Logger,
		lru:   list.New(),
		cache: make(map[[32]byte]*entry, 1024),
		sem:   make(chan struct{}, cfg.MaxInflight),
	}, nil
}

func (c *Client) Close() error { return c.conn.Close() }

// Conn 暴露底层连接(与别的 client 包一致,便于同一进程复用)。
func (c *Client) Conn() *grpc.ClientConn { return c.conn }

// Authenticate 实现 authcontract.Authenticator。
func (c *Client) Authenticate(ctx context.Context, token, device string) (int64, error) {
	// 空 token 不查上游:认证服务没必要为它做一次查询,而且空串在缓存里
	// 会变成一个永远命中的 key。
	if token == "" {
		return 0, authcontract.ErrAuthFailed
	}
	key := sha256.Sum256([]byte(token))

	if uid, fresh, ok := c.get(key); ok && fresh {
		if uid == 0 {
			// 负缓存:上游明确判过无效的 token,不必再问一次。
			c.negative.Add(1)
			return 0, authcontract.ErrAuthFailed
		}
		c.hits.Add(1)
		return uid, nil
	}
	c.misses.Add(1)

	// 熔断打开时直接走 stale,不回源 —— 这是「上游挂起」场景的关键:
	// 每次回源都要等满 Timeout,重连风暴会把认证吞吐钉死。冷却期本身就是
	// 用几次失败换来的「别再试了」的结论。
	if c.breakerOpen() {
		if uid, _, ok := c.get(key); ok && uid > 0 {
			c.stales.Add(1)
			return uid, nil
		}
	}

	// 单飞的 context 不能直接用调用方的:第一个调用者因为客户端断开而取消时,
	// 其他等待者会一起拿到 context.Canceled —— 表现为「别人的连接被我的
	// 断开带崩了」。WithoutCancel 保留 trace 等值,只去掉取消传播。
	v, err, _ := c.sf.Do(string(key[:]), func() (any, error) {
		// 等待期间可能已经有人填好了缓存。
		if uid, fresh, ok := c.get(key); ok && fresh {
			return uid, nil
		}
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.cfg.Timeout)
		defer cancel()
		return c.verify(sctx, token, device, key)
	})
	if err != nil {
		// 认证服务明确说"这个 token 不行":确定性拒绝。
		//
		// 这时**不能**用 stale 兜底(否则被吊销的 token 在兜底窗口内还能用),
		// 而且要立刻删缓存 —— 虽然走到这里说明缓存已经不新鲜了,但同一次
		// 上游调用可能覆盖多个等待者,删掉能让下一次直接回源而不是再兜一次。
		if isRejection(err) {
			c.remove(key)
			// 负缓存:确定性拒绝写一个短 TTL 的 uid=0 条目,挡重连风暴。
			c.putNegative(key)
			return 0, authcontract.ErrAuthFailed
		}
		// 熔断:上游连续失败时不再逐次等 Timeout,直接走 stale。
		c.recordBreakerFailure()
		if c.breakerOpen() {
			if uid, _, ok := c.get(key); ok && uid > 0 {
				c.stales.Add(1)
				return uid, nil
			}
		}
		// 暂时性故障(超时/连不上/内部错误)。已认证过的用户在 StaleTTL 内
		// 仍可重连——这就是 stale 窗口的全部用途。
		if uid, _, ok := c.get(key); ok && uid > 0 {
			c.stales.Add(1)
			// 日志采样:上游挂起时每个 stale 命中都会失败一次,重连风暴下
			// 逐条 Warn 会把日志打满。
			if n := c.stales.Load(); n <= 100 || n&(n-1) == 0 {
				c.log.Warn("auth: 上游不可用,使用过期缓存",
					"token_prefix", tokenPrefix(key), "total_stale", n, "err", err)
			}
			return uid, nil
		}
		c.upstream.Add(1)
		return 0, authcontract.ErrAuthFailed
	}
	return v.(int64), nil
}

// isRejection 区分「认证服务检查过并拒绝」与「认证服务没给出答案」。
//
// 两者的处理必须相反:前者要立刻生效(删缓存、不兜底),后者要尽量放行
// (stale 兜底),因为一个是安全判断,另一个是可用性问题。
//
// 只认 Unauthenticated / PermissionDenied。InvalidArgument 也算拒绝:
// 那是「token 格式我不认识」,重试不会变好。
func isRejection(err error) bool {
	switch status.Code(err) {
	case codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument:
		return true
	}
	return false
}

// verify 回源一次。ctx 已带 Timeout。
func (c *Client) verify(ctx context.Context, token, device string, key [32]byte) (int64, error) {
	// 信号量而不是令牌桶:要约束的是「同时压在上游的请求数」,那是上游
	// 最容易被拖垮的维度。速率限制还需要一个时钟和定期补充,而这里
	// 认证本身就是低频路径(一次连接一次)。
	select {
	case c.sem <- struct{}{}:
		defer func() { <-c.sem }()
	case <-ctx.Done():
		c.rejected.Add(1)
		return 0, fmt.Errorf("authclient: 上游并发已满: %w", ctx.Err())
	}

	resp, err := c.svc.Verify(ctx, &authv1.VerifyRequest{Token: token, Device: device})
	if err != nil {
		return 0, fmt.Errorf("authclient: verify: %w", err)
	}
	if resp.GetUid() <= 0 {
		// 上游没报错但给了 0:它是检查过的,答案是「无效」。proto 契约
		// (auth.proto 的错误约定)把「token 无效」归入 UNAUTHENTICATED ——
		// 拒绝,不能用 stale 兜底。这里本地构造同一个 status,让 isRejection
		// 统一判定,而不是在 Authenticate 里特判错误类型:拒绝的语义只在
		// 一个地方存在。
		//
		// 也不缓存:缓存一个 uid=0 的项会让后续同 token 的请求「命中」然后
		// 被拒绝,看起来一样,但它占着 LRU 位置且永远不会被上游纠正。
		return 0, status.Error(codes.Unauthenticated, "verify returned no uid")
	}
	c.resetBreaker()
	c.put(key, resp.GetUid(), resp.GetExpiresAt())
	return resp.GetUid(), nil
}

// putNegative 写一个 uid=0 的负缓存条目(过期即被 get 清掉)。
func (c *Client) putNegative(key [32]byte) {
	now := time.Now()
	fresh := now.Add(c.cfg.NegativeTTL)
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.cache[key]; ok {
		e.uid, e.fresh, e.stale = 0, fresh, fresh
		c.lru.MoveToFront(e.elem)
		return
	}
	e := &entry{key: key, uid: 0, fresh: fresh, stale: fresh}
	e.elem = c.lru.PushFront(e)
	c.cache[key] = e
	for len(c.cache) > c.cfg.CacheSize {
		last := c.lru.Back()
		if last == nil {
			break
		}
		old := last.Value.(*entry)
		c.lru.Remove(old.elem)
		delete(c.cache, old.key)
	}
}

// breakerOpen 判断熔断是否处于冷却期。
func (c *Client) breakerOpen() bool {
	until := c.breakerUntil.Load()
	return until > 0 && time.Now().UnixNano() < until
}

// recordBreakerFailure 记一次暂时性失败;连续失败达阈值后打开冷却。
func (c *Client) recordBreakerFailure() {
	if c.breakerFailures.Add(1) < int64(c.cfg.BreakerThreshold) {
		return
	}
	c.breakerUntil.Store(time.Now().Add(c.cfg.BreakerCooldown).UnixNano())
	c.breakerFailures.Store(0)
}

// resetBreaker 在上游恢复时清掉熔断状态。
func (c *Client) resetBreaker() {
	c.breakerFailures.Store(0)
	c.breakerUntil.Store(0)
}

func (c *Client) put(key [32]byte, uid int64, expiresAt int64) {
	now := time.Now()
	fresh := now.Add(c.cfg.CacheTTL)
	if expiresAt > 0 {
		if exp := time.Unix(expiresAt, 0); exp.Before(fresh) {
			fresh = exp
		}
	}
	// token 已经过期:不缓存。认证服务返回一个过去的时间点,等价于
	// 「别缓存这条」—— 直接丢掉比存一个立刻过期的项干净。
	if !fresh.After(now) {
		return
	}
	stale := fresh.Add(c.cfg.StaleTTL)

	c.mu.Lock()
	defer c.mu.Unlock()

	if e, ok := c.cache[key]; ok {
		e.uid, e.fresh, e.stale = uid, fresh, stale
		c.lru.MoveToFront(e.elem)
		return
	}
	for len(c.cache) >= c.cfg.CacheSize {
		back := c.lru.Back()
		if back == nil {
			break
		}
		old := back.Value.(*entry)
		c.lru.Remove(back)
		delete(c.cache, old.key)
	}
	e := &entry{key: key, uid: uid, fresh: fresh, stale: stale}
	e.elem = c.lru.PushFront(e)
	c.cache[key] = e
}

// get 返回 (uid, 是否新鲜, 是否存在)。
//
// 存在但不新鲜 = 只能兜底,不能直接放行。
func (c *Client) get(key [32]byte) (int64, bool, bool) {
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	e, ok := c.cache[key]
	if !ok {
		return 0, false, false
	}
	if !now.Before(e.stale) {
		c.lru.Remove(e.elem)
		delete(c.cache, key)
		return 0, false, false
	}
	c.lru.MoveToFront(e.elem)
	return e.uid, now.Before(e.fresh), true
}

// remove 删掉一条缓存。认证服务明确拒绝时调用:吊销要在下一次请求上立刻
// 生效,而不是等着失效时间到。
func (c *Client) remove(key [32]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.cache[key]; ok {
		c.lru.Remove(e.elem)
		delete(c.cache, key)
	}
}

// Stats 是自启动以来的累计计数。缓存命中率是判断 TTL 是否合理的唯一依据。
type Stats struct {
	Hit      int64 // 新鲜命中,没回源
	Miss     int64 // 回源(含单飞合并后的等待者)
	Stale    int64 // 上游失败时用过期缓存兜底
	Upstream int64 // 上游失败且无缓存可用
	Rejected int64 // 并发已满且等到超时
	Negative int64 // 负缓存命中(确定性拒绝的短 TTL 缓存)
	Breaker  bool  // 熔断是否处于冷却期
}

func (c *Client) Stats() Stats {
	return Stats{
		Negative: c.negative.Load(),
		Breaker:  c.breakerOpen(),
		Hit:      c.hits.Load(),
		Miss:     c.misses.Load(),
		Stale:    c.stales.Load(),
		Upstream: c.upstream.Load(),
		Rejected: c.rejected.Load(),
	}
}

// tokenPrefix 取哈希前 4 字节做日志标识。可用来把同一 token 的多条日志
// 串起来,又不能反推出 token。
func tokenPrefix(key [32]byte) string {
	return hex.EncodeToString(key[:4])
}

var _ authcontract.Authenticator = (*Client)(nil)
