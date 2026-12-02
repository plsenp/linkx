package authclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/plsenp/linkx/internal/gateway"
	authv1 "github.com/plsenp/linkx/proto/linkx/auth/v1"
)

// fakeAuth 是认证服务的替身。它记录调用次数与最后一次请求 —— 缓存、单飞、
// 限流这三件事的正确性都只能从「上游被调了几次」看出来。
type fakeAuth struct {
	authv1.UnimplementedAuthServiceServer

	mu    sync.Mutex
	calls []*authv1.VerifyRequest
	fn    func(ctx context.Context, req *authv1.VerifyRequest) (*authv1.VerifyResponse, error)
}

func (f *fakeAuth) Verify(ctx context.Context, req *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
	f.mu.Lock()
	f.calls = append(f.calls, req)
	fn := f.fn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return &authv1.VerifyResponse{Uid: 7}, nil
}

func (f *fakeAuth) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeAuth) last() *authv1.VerifyRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		return nil
	}
	return f.calls[len(f.calls)-1]
}

// start 起一个真的 gRPC server(bufconn,不占端口)。验证的是编解码与错误映射,
// 而不只是 client 的本地逻辑。
func start(t *testing.T, f *fakeAuth, cfg Config) *Client {
	t.Helper()
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	authv1.RegisterAuthServiceServer(gs, f)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	c, err := New(conn, cfg)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	return c
}

func TestAuthenticateCachesAndPassesDevice(t *testing.T) {
	f := &fakeAuth{}
	c := start(t, f, Config{})

	for i := 0; i < 3; i++ {
		uid, err := c.Authenticate(context.Background(), "tk-1", "ios:abc")
		if err != nil || uid != 7 {
			t.Fatalf("第 %d 次 = (%d, %v)", i+1, uid, err)
		}
	}
	if n := f.count(); n != 1 {
		t.Fatalf("上游被调了 %d 次,期望 1(后两次应命中缓存)", n)
	}
	if got := f.last().GetDevice(); got != "ios:abc" {
		t.Fatalf("device = %q,期望原样透传", got)
	}
	if s := c.Stats(); s.Hit != 2 || s.Miss != 1 {
		t.Fatalf("stats = %+v,期望 Hit=2 Miss=1", s)
	}
}

// 空 token 不能占缓存,也不能回源 —— 否则它会变成一个永远命中的 key。
func TestAuthenticateRejectsEmptyTokenWithoutUpstream(t *testing.T) {
	f := &fakeAuth{}
	c := start(t, f, Config{})

	if _, err := c.Authenticate(context.Background(), "", "d"); !errors.Is(err, gateway.ErrAuthFailed) {
		t.Fatalf("空 token 应当拒绝,得到 %v", err)
	}
	if f.count() != 0 {
		t.Fatalf("空 token 不该回源,上游被调了 %d 次", f.count())
	}
}

// uid=0 是「认证服务检查过并判定无效」:必须拒绝,并写一个短 TTL 的负缓存
// (CL-02)。原来「不缓存」的写法会让重连风暴里同一个坏 token 每次都打上游;
// 负缓存把这类确定性拒绝挡住,且过期后自然会重新回源。
func TestAuthenticateCachesDeterministicRejection(t *testing.T) {
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		return &authv1.VerifyResponse{Uid: 0}, nil
	}}
	c := start(t, f, Config{})

	for i := 0; i < 3; i++ {
		if _, err := c.Authenticate(context.Background(), "tk-x", "d"); !errors.Is(err, gateway.ErrAuthFailed) {
			t.Fatalf("uid=0 应当拒绝,得到 %v", err)
		}
	}
	if n := f.count(); n != 1 {
		t.Fatalf("上游被调了 %d 次,期望 1(确定性拒绝走负缓存)", n)
	}
	if got := c.Stats().Negative; got != 2 {
		t.Fatalf("负缓存命中 = %d, want 2", got)
	}
}

// TestAuthenticateBreakerFallsBackToStale 验证熔断:上游持续失败时,
// 已有缓存的请求在冷却期内直接走 stale,不再逐次等满 Timeout。
func TestAuthenticateBreakerFallsBackToStale(t *testing.T) {
	var fail atomic.Bool
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		if fail.Load() {
			return nil, status.Error(codes.Unavailable, "down")
		}
		return &authv1.VerifyResponse{Uid: 7}, nil
	}}
	c := start(t, f, Config{
		CacheTTL:         10 * time.Millisecond,
		StaleTTL:         time.Minute,
		BreakerThreshold: 2,
		BreakerCooldown:  time.Minute,
	})

	// 先建立一条新鲜缓存,等它过期(变 stale)。
	if uid, err := c.Authenticate(context.Background(), "tk-b", "d"); err != nil || uid != 7 {
		t.Fatalf("warm: uid=%d err=%v", uid, err)
	}
	time.Sleep(15 * time.Millisecond)
	fail.Store(true)

	// 连续两次暂时性失败后熔断打开;第三次应直接走 stale(不再回源)。
	for i := 0; i < 3; i++ {
		if uid, err := c.Authenticate(context.Background(), "tk-b", "d"); err != nil || uid != 7 {
			t.Fatalf("call %d: uid=%d err=%v(应走 stale 兜底)", i, uid, err)
		}
	}
	st := c.Stats()
	if !st.Breaker {
		t.Fatal("熔断应处于冷却期")
	}
	if st.Stale == 0 {
		t.Fatal("应有 stale 兜底计数")
	}
	// 上游调用次数 = 1(预热) + 2(触发熔断) —— 第三次没回源。
	if n := f.count(); n != 3 {
		t.Fatalf("上游被调了 %d 次, want 3(熔断后不再回源)", n)
	}
}

func TestAuthenticatePropagatesUnavailable(t *testing.T) {
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		return nil, status.Error(codes.Unavailable, "down")
	}}
	c := start(t, f, Config{})

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); !errors.Is(err, gateway.ErrAuthFailed) {
		t.Fatalf("上游不可用且无缓存时应当拒绝,得到 %v", err)
	}
	if s := c.Stats(); s.Upstream != 1 {
		t.Fatalf("stats = %+v,期望 Upstream=1", s)
	}
}

// stale 窗口只在「认证服务没给出答案」时生效。这是可用性与吊销延迟的
// 交换:认证服务滚动发布 30 秒,已认证的用户不该因此全部掉线。
func TestAuthenticateStaleFallbackOnUpstreamFailure(t *testing.T) {
	down := false
	var mu sync.Mutex
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		mu.Lock()
		d := down
		mu.Unlock()
		if d {
			return nil, status.Error(codes.Unavailable, "down")
		}
		return &authv1.VerifyResponse{Uid: 7}, nil
	}}
	c := start(t, f, Config{
		CacheTTL: 40 * time.Millisecond,
		StaleTTL: time.Second,
	})

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
		t.Fatalf("首次认证: %v", err)
	}
	time.Sleep(60 * time.Millisecond) // 越过新鲜期,但还没到 stale 边界

	mu.Lock()
	down = true
	mu.Unlock()

	uid, err := c.Authenticate(context.Background(), "tk-1", "d")
	if err != nil || uid != 7 {
		t.Fatalf("stale 兜底失败 = (%d, %v)", uid, err)
	}
	if s := c.Stats(); s.Stale != 1 {
		t.Fatalf("stats = %+v,期望 Stale=1", s)
	}
}

// 认证服务明确说 token 不行时,不能拿 stale 兜底 —— 那等于被吊销的 token
// 在兜底窗口内还能继续用。
func TestAuthenticateRejectionDoesNotUseStale(t *testing.T) {
	revoked := false
	var mu sync.Mutex
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		mu.Lock()
		r := revoked
		mu.Unlock()
		if r {
			return nil, status.Error(codes.Unauthenticated, "revoked")
		}
		return &authv1.VerifyResponse{Uid: 7}, nil
	}}
	c := start(t, f, Config{
		CacheTTL: 40 * time.Millisecond,
		StaleTTL: time.Second,
	})

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
		t.Fatalf("首次认证: %v", err)
	}
	time.Sleep(60 * time.Millisecond)

	mu.Lock()
	revoked = true
	mu.Unlock()

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); !errors.Is(err, gateway.ErrAuthFailed) {
		t.Fatalf("已吊销的 token 必须拒绝,得到 %v", err)
	}
	if s := c.Stats(); s.Stale != 0 {
		t.Fatalf("不该走 stale 兜底,stats = %+v", s)
	}
}

// uid=0 与 status 拒绝是同一件事:proto 契约写明「0 或负数一律视为无效」,
// 错误约定里「无效」归 UNAUTHENTICATED —— 拒绝,不用 stale 兜底。否则一个
// 用「成功响应 + uid=0」表达吊销的上游,会在 stale 窗口内继续放行旧身份。
func TestAuthenticateZeroUIDDoesNotUseStale(t *testing.T) {
	zero := false
	var mu sync.Mutex
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		mu.Lock()
		z := zero
		mu.Unlock()
		if z {
			return &authv1.VerifyResponse{Uid: 0}, nil // 成功响应,但无效
		}
		return &authv1.VerifyResponse{Uid: 7}, nil
	}}
	c := start(t, f, Config{
		CacheTTL: 40 * time.Millisecond,
		StaleTTL: time.Second,
	})

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
		t.Fatalf("首次认证: %v", err)
	}
	time.Sleep(60 * time.Millisecond) // 越过新鲜期,进入 stale 窗口

	mu.Lock()
	zero = true
	mu.Unlock()

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); !errors.Is(err, gateway.ErrAuthFailed) {
		t.Fatalf("uid=0 是明确拒绝,必须生效,得到 %v", err)
	}
	if s := c.Stats(); s.Stale != 0 {
		t.Fatalf("uid=0 不能走 stale 兜底,stats = %+v", s)
	}
}

// expires_at 早于 CacheTTL 时,以 expires_at 为准。这是认证服务表达
// 「这个 token 马上就要过期,别缓存太久」的唯一手段。
func TestAuthenticateHonorsShortExpiry(t *testing.T) {
	if testing.Short() {
		t.Skip("要等 1 秒量级")
	}
	exp := time.Now().Add(time.Second).Unix()
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		return &authv1.VerifyResponse{Uid: 7, ExpiresAt: exp}, nil
	}}
	c := start(t, f, Config{CacheTTL: time.Hour})

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
		t.Fatalf("首次认证: %v", err)
	}
	if n := f.count(); n != 1 {
		t.Fatalf("首次之后上游 = %d 次", n)
	}

	time.Sleep(1100 * time.Millisecond)
	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
		t.Fatalf("过期后重认证: %v", err)
	}
	if n := f.count(); n != 2 {
		t.Fatalf("上游 = %d 次,期望 2(expires_at 应覆盖 CacheTTL)", n)
	}
}

// 返回一个已经过去的时间 = 「别缓存」。常见于 token 即将失效的那次验证。
func TestAuthenticateDoesNotCacheAlreadyExpired(t *testing.T) {
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		return &authv1.VerifyResponse{Uid: 7, ExpiresAt: time.Now().Add(-time.Hour).Unix()}, nil
	}}
	c := start(t, f, Config{})

	for i := 0; i < 2; i++ {
		if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
			t.Fatalf("第 %d 次: %v", i+1, err)
		}
	}
	if n := f.count(); n != 2 {
		t.Fatalf("上游 = %d 次,期望 2(不缓存)", n)
	}
}

// 单飞:重连风暴里同一个 token 会同时 miss,缓存挡不住这一层。
func TestAuthenticateSingleflight(t *testing.T) {
	f := &fakeAuth{fn: func(context.Context, *authv1.VerifyRequest) (*authv1.VerifyResponse, error) {
		time.Sleep(50 * time.Millisecond) // 把并发窗口拉开
		return &authv1.VerifyResponse{Uid: 7}, nil
	}}
	c := start(t, f, Config{})

	const n = 50
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			uid, err := c.Authenticate(context.Background(), "tk-storm", "d")
			if err != nil || uid != 7 {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("并发认证失败: %v", err)
	}
	if got := f.count(); got != 1 {
		t.Fatalf("上游被调了 %d 次,期望 1(单飞)", got)
	}
}

// LRU 上限必须真的生效:无上限的缓存就是内存泄漏,而这条路的内存由
// 「有多少个不同 token」决定,那是攻击者可控的。
func TestCacheEvictsLRU(t *testing.T) {
	f := &fakeAuth{}
	c := start(t, f, Config{CacheSize: 2})

	for _, tk := range []string{"a", "b"} {
		if _, err := c.Authenticate(context.Background(), tk, "d"); err != nil {
			t.Fatalf("认证 %s: %v", tk, err)
		}
	}
	// 访问 a,让它变成最近使用;淘汰的应该是 b。
	if _, err := c.Authenticate(context.Background(), "a", "d"); err != nil {
		t.Fatalf("重认证 a: %v", err)
	}
	if _, err := c.Authenticate(context.Background(), "c", "d"); err != nil {
		t.Fatalf("认证 c: %v", err)
	}
	before := f.count()

	if _, err := c.Authenticate(context.Background(), "a", "d"); err != nil {
		t.Fatalf("再次认证 a: %v", err)
	}
	if f.count() != before {
		t.Fatal("a 刚被访问过,不该被淘汰")
	}

	if _, err := c.Authenticate(context.Background(), "b", "d"); err != nil {
		t.Fatalf("认证 b: %v", err)
	}
	if f.count() == before {
		t.Fatal("b 应当已被淘汰,需要回源")
	}
}

// 过期条目要在读的时候消失,而不是靠 LRU 淘汰 —— 否则「很久没人用的
// 过期项」会一直占着容量。
func TestExpiredEntryIsRemovedOnRead(t *testing.T) {
	f := &fakeAuth{}
	c := start(t, f, Config{
		CacheTTL:  20 * time.Millisecond,
		StaleTTL:  20 * time.Millisecond,
		CacheSize: 10,
	})

	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
		t.Fatalf("认证: %v", err)
	}
	time.Sleep(60 * time.Millisecond)

	c.mu.Lock()
	n := len(c.cache)
	c.mu.Unlock()
	if n != 1 {
		t.Fatalf("睡前缓存项 = %d", n)
	}

	// 一次读会顺手删掉它(即便随后又回源填了新的,数量仍是 1)。
	if _, err := c.Authenticate(context.Background(), "tk-1", "d"); err != nil {
		t.Fatalf("重认证: %v", err)
	}
	if s := c.Stats(); s.Miss != 2 {
		t.Fatalf("stats = %+v,期望 Miss=2", s)
	}
}
