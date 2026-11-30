package presence_test

// 集成测试:需要真实 Redis(>= 7.4)。
//
//	REDIS_TEST_ADDR=127.0.0.1:6379 go test ./presence/ -v
//
// 没配就 skip,所以没有 Redis 的机器上 `go test ./...` 仍然能过。
// 每个用例用独立的 key 前缀,不 FLUSHDB —— 同一个 Redis 可能被别的用例共用。

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/redis/rueidis"

	"github.com/plsenp/linkx/internal/presence"
)

func testClient(t *testing.T) rueidis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		t.Skip("REDIS_TEST_ADDR 未设置,跳过 presence 集成测试")
	}
	rdb, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{addr}})
	if err != nil {
		t.Fatalf("connect redis %s: %v", addr, err)
	}
	t.Cleanup(rdb.Close)
	return rdb
}

// testRegistry 每个用例一个独立前缀:同一测试重复跑(count=2)不会互相干扰。
func testRegistry(t *testing.T, rdb rueidis.CommandClient, gateway string, opts ...func(*presence.Config)) *presence.Registry {
	t.Helper()
	cfg := presence.Config{
		Client:  rdb,
		Gateway: gateway,
		TTL:     10 * time.Second,
		// Refresh 留默认值(TTL/3)。测试不启动 Run,续期只会由 RefreshOnce
		// 手动触发,所以这个值不会被用到 —— 但也不能随便设成大于 TTL,
		// 那会被 New 的校验挡住(校验本身是对的)。
		KeyPrefix: fmt.Sprintf("test:%s:%d:", t.Name(), time.Now().UnixNano()),
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	for _, o := range opts {
		o(&cfg)
	}
	reg, err := presence.New(cfg)
	if err != nil {
		t.Fatalf("presence.New: %v", err)
	}
	return reg
}

// hTTL 读单个 field 的剩余 TTL:>=0 有 TTL,-1 有 field 无 TTL,-2 不存在。
func hTTL(ctx context.Context, rdb rueidis.CommandClient, key, field string) ([]int64, error) {
	return rdb.Do(ctx, rdb.B().Httl().Key(key).Fields().Numfields(1).Field(field).Build()).AsIntSlice()
}

func TestCheckAcceptsSupportedRedis(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080")
	if err := reg.Check(context.Background()); err != nil {
		t.Fatalf("Check on a Redis >= 7.4 should pass: %v", err)
	}
}

func TestRegisterAndLookup(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080")
	ctx := context.Background()

	if err := reg.Register(ctx, 1001, "sid-a"); err != nil {
		t.Fatalf("register: %v", err)
	}
	gws, err := reg.Lookup(ctx, 1001)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(gws) != 1 || gws[0] != "10.0.0.1:8080" {
		t.Fatalf("lookup = %v, want [10.0.0.1:8080]", gws)
	}
}

func TestLookupUnknownUser(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080")

	gws, err := reg.Lookup(context.Background(), 999999)
	if err != nil {
		t.Fatalf("lookup of unknown user must not error: %v", err)
	}
	if len(gws) != 0 {
		t.Fatalf("lookup = %v, want empty", gws)
	}
}

// 同一用户在同一网关上的多条连接:Lookup 必须去重成一个地址,
// 否则推送方会对同一个网关发 N 次同样的请求。
func TestLookupDedupesSameGateway(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080")
	ctx := context.Background()

	for _, sid := range []string{"sid-a", "sid-b", "sid-c"} {
		if err := reg.Register(ctx, 2001, sid); err != nil {
			t.Fatalf("register %s: %v", sid, err)
		}
	}
	gws, err := reg.Lookup(ctx, 2001)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(gws) != 1 {
		t.Fatalf("lookup = %v, want one deduped gateway", gws)
	}
}

// 同一用户在多网关:返回多个地址,推送方各发一次。
func TestLookupAcrossGateways(t *testing.T) {
	rdb := testClient(t)
	// 两个 Registry 必须共享同一个 key 前缀,才能看到同一个 hash ——
	// 它们代表两台网关。前缀默认带测试名,这里显式覆盖成共享的。
	prefix := fmt.Sprintf("test:shared:%d:", time.Now().UnixNano())
	cfg := presence.Config{
		Client:    rdb,
		TTL:       10 * time.Second,
		KeyPrefix: prefix,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	cfg.Gateway = "10.0.0.1:8080"
	ga, err := presence.New(cfg)
	if err != nil {
		t.Fatalf("new a: %v", err)
	}
	cfg.Gateway = "10.0.0.2:8080"
	gb, err := presence.New(cfg)
	if err != nil {
		t.Fatalf("new b: %v", err)
	}

	ctx := context.Background()
	if err := ga.Register(ctx, 3001, "sid-on-a"); err != nil {
		t.Fatalf("register on a: %v", err)
	}
	if err := gb.Register(ctx, 3001, "sid-on-b"); err != nil {
		t.Fatalf("register on b: %v", err)
	}

	got, err := ga.Lookup(ctx, 3001)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("lookup = %v, want two gateways", got)
	}
	seen := map[string]bool{got[0]: true, got[1]: true}
	if !seen["10.0.0.1:8080"] || !seen["10.0.0.2:8080"] {
		t.Fatalf("lookup = %v, want both gateways", got)
	}
}

func TestUnregisterRemovesOnlyItsOwnField(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080")
	ctx := context.Background()

	if err := reg.Register(ctx, 4001, "sid-a"); err != nil {
		t.Fatalf("register a: %v", err)
	}
	if err := reg.Register(ctx, 4001, "sid-b"); err != nil {
		t.Fatalf("register b: %v", err)
	}
	if err := reg.Unregister(ctx, 4001, "sid-a"); err != nil {
		t.Fatalf("unregister a: %v", err)
	}
	reg.FlushDeletes(ctx) // 删除由 Run 的 tick 批量执行,测试里显式刷一次

	// 另一个连接的 field 必须还在:这正是 field 用 sid 而不是设备号的理由。
	gws, err := reg.Lookup(ctx, 4001)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(gws) != 1 {
		t.Fatalf("lookup = %v, want the remaining gateway", gws)
	}

	if err := reg.Unregister(ctx, 4001, "sid-b"); err != nil {
		t.Fatalf("unregister b: %v", err)
	}
	reg.FlushDeletes(ctx)
	gws, _ = reg.Lookup(ctx, 4001)
	if len(gws) != 0 {
		t.Fatalf("lookup = %v, want empty after both unregistered", gws)
	}
}

// 注销必须幂等:重复注销(比如 OnDeauthed 与 OnClose 都调)不能报错。
func TestUnregisterIsIdempotent(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080")
	ctx := context.Background()

	if err := reg.Register(ctx, 5001, "sid-a"); err != nil {
		t.Fatalf("register: %v", err)
	}
	for i := 0; i < 3; i++ {
		if err := reg.Unregister(ctx, 5001, "sid-a"); err != nil {
			t.Fatalf("unregister #%d: %v", i+1, err)
		}
	}
	// 注销从未注册过的也应当成功。
	if err := reg.Unregister(ctx, 5001, "sid-never"); err != nil {
		t.Fatalf("unregister unknown sid: %v", err)
	}
}

// field 级的 TTL 必须真的生效:连接不断开、但续期停了(进程崩了),
// 到点后必须从 Redis 里消失,否则推送会一直往一个死网关打。
func TestFieldTTLExpires(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080", func(c *presence.Config) {
		// 不续期,模拟进程已经崩了。Refresh 用默认值即可:测试不跑 Run。
		c.TTL = time.Second
	})
	ctx := context.Background()

	if err := reg.Register(ctx, 6001, "sid-a"); err != nil {
		t.Fatalf("register: %v", err)
	}
	if gws, _ := reg.Lookup(ctx, 6001); len(gws) != 1 {
		t.Fatal("precondition: not registered")
	}

	// HEXPIRE 是秒级精度,留够余量。
	time.Sleep(1500 * time.Millisecond)

	gws, err := reg.Lookup(ctx, 6001)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(gws) != 0 {
		t.Fatalf("field survived its TTL: %v", gws)
	}
}

// 续期要能把「被删掉的 field」补回来(Redis 重启、被驱逐、上次写入失败)。
func TestRefreshRepairsMissingField(t *testing.T) {
	rdb := testClient(t)
	prefix := fmt.Sprintf("test:repair:%d:", time.Now().UnixNano())
	reg := testRegistry(t, rdb, "10.0.0.1:8080", func(c *presence.Config) {
		c.KeyPrefix = prefix
	})
	ctx := context.Background()

	if err := reg.Register(ctx, 7001, "sid-a"); err != nil {
		t.Fatalf("register: %v", err)
	}
	// 模拟 Redis 侧数据丢失。
	if err := rdb.Do(ctx, rdb.B().Del().Key(prefix+"7001").Build()).Error(); err != nil {
		t.Fatalf("del: %v", err)
	}

	reg.RefreshOnce(ctx)

	gws, err := reg.Lookup(ctx, 7001)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(gws) != 1 {
		t.Fatalf("refresh did not restore the field: %v", gws)
	}

	// 补写的 field 必须带 TTL,否则就是一个永不过期的幽灵在线。
	ttls, err := hTTL(ctx, rdb, prefix+"7001", "sid-a")
	if err != nil {
		t.Fatalf("httl: %v", err)
	}
	if len(ttls) != 1 || ttls[0] < 0 {
		t.Fatalf("repaired field has no TTL: %v", ttls)
	}
}

// HSET 成功但 HEXPIRE 没执行(进程在两次调用之间被杀)会留下一个没有 TTL 的
// field —— 那是唯一能产生「永不过期幽灵在线」的路径,续期必须修掉它。
func TestRefreshRepairsMissingTTL(t *testing.T) {
	rdb := testClient(t)
	prefix := fmt.Sprintf("test:notll:%d:", time.Now().UnixNano())
	reg := testRegistry(t, rdb, "10.0.0.1:8080", func(c *presence.Config) {
		c.KeyPrefix = prefix
	})
	ctx := context.Background()

	// 绕过 Register 直接写一个没有 TTL 的 field。
	if err := rdb.Do(ctx, rdb.B().Hset().Key(prefix+"8001").
		FieldValue().FieldValue("sid-a", "10.0.0.1:8080").Build()).Error(); err != nil {
		t.Fatalf("hset: %v", err)
	}
	// 让 Registry 认为这条连接是自己注册的。
	if err := reg.Register(ctx, 8001, "sid-a"); err != nil {
		t.Fatalf("register: %v", err)
	}
	// Register 会把 TTL 设上;再清掉,模拟 pipeline 只执行了一半。
	if err := rdb.Do(ctx, rdb.B().Hpersist().Key(prefix+"8001").
		Fields().Numfields(1).Field("sid-a").Build()).Error(); err != nil {
		t.Fatalf("hpersist: %v", err)
	}
	if ttls, _ := hTTL(ctx, rdb, prefix+"8001", "sid-a"); len(ttls) != 1 || ttls[0] != -1 {
		t.Fatalf("precondition: field should have no TTL, got %v", ttls)
	}

	reg.RefreshOnce(ctx)

	ttls, err := hTTL(ctx, rdb, prefix+"8001", "sid-a")
	if err != nil {
		t.Fatalf("httl: %v", err)
	}
	if len(ttls) != 1 || ttls[0] < 0 {
		t.Fatalf("refresh did not restore the TTL: %v", ttls)
	}
}

// 续期不能把已经注销的连接又救回来:本地账本在 Unregister 时就删掉了。
func TestRefreshDoesNotResurrectUnregistered(t *testing.T) {
	rdb := testClient(t)
	reg := testRegistry(t, rdb, "10.0.0.1:8080")
	ctx := context.Background()

	if err := reg.Register(ctx, 9001, "sid-a"); err != nil {
		t.Fatalf("register: %v", err)
	}
	if err := reg.Unregister(ctx, 9001, "sid-a"); err != nil {
		t.Fatalf("unregister: %v", err)
	}
	reg.FlushDeletes(ctx)

	reg.RefreshOnce(ctx)

	gws, err := reg.Lookup(ctx, 9001)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(gws) != 0 {
		t.Fatalf("refresh resurrected an unregistered session: %v", gws)
	}
}

// 参数校验:这些是调用方的 bug,应当在构造时就报出来。
func TestNewRejectsBadConfig(t *testing.T) {
	rdb := testClient(t)
	cases := []struct {
		name string
		cfg  presence.Config
	}{
		{"no client", presence.Config{Gateway: "a:1"}},
		{"no gateway", presence.Config{Client: rdb}},
		{"refresh >= ttl", presence.Config{Client: rdb, Gateway: "a:1", TTL: time.Second, Refresh: time.Second}},
		// HEXPIRE 只认整数秒,亚秒 TTL 会被截断成 0 —— 那等于注册完立刻过期。
		{"ttl below 1s", presence.Config{Client: rdb, Gateway: "a:1", TTL: 500 * time.Millisecond}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := presence.New(tc.cfg); err == nil {
				t.Fatal("want error, got nil")
			}
		})
	}
}

// ErrFieldTTLUnsupported 必须能被 errors.Is 认出来:调用方靠它决定「退出」
// 还是「降级继续」。这里只验证哨兵本身可用,真实旧版本 Redis 无法在 CI 里模拟。
func TestFieldTTLErrorIsDistinguishable(t *testing.T) {
	wrapped := fmt.Errorf("%w: unknown command 'HEXPIRE'", presence.ErrFieldTTLUnsupported)
	if !errors.Is(wrapped, presence.ErrFieldTTLUnsupported) {
		t.Fatal("wrapped error must match the sentinel")
	}
	if errors.Is(errors.New("dial tcp: connection refused"), presence.ErrFieldTTLUnsupported) {
		t.Fatal("connectivity error must not match the capability sentinel")
	}
}

// TestLookupsBatch 一次查询覆盖「部分在线、部分离线、多网关」三种情况。
//
// 它同时验证 Reader 能独立构造:pusher 没有「本网关地址」,不该为了查在线
// 状态去伪造一个。
func TestLookupsBatch(t *testing.T) {
	rdb := testClient(t)
	prefix := fmt.Sprintf("test:batch:%d:", time.Now().UnixNano())

	cfg := presence.Config{
		Client:    rdb,
		TTL:       10 * time.Second,
		KeyPrefix: prefix,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	cfg.Gateway = "10.0.0.1:8080"
	ga, err := presence.New(cfg)
	if err != nil {
		t.Fatalf("new a: %v", err)
	}
	cfg.Gateway = "10.0.0.2:8080"
	gb, err := presence.New(cfg)
	if err != nil {
		t.Fatalf("new b: %v", err)
	}

	ctx := context.Background()
	// 5001 两端都在 ga;5002 在 gb;5003 谁都不在线。
	for _, r := range []struct {
		reg *presence.Registry
		uid int64
		sid string
	}{
		{ga, 5001, "a1"}, {ga, 5001, "a2"}, {gb, 5002, "b1"},
	} {
		if err := r.reg.Register(ctx, r.uid, r.sid); err != nil {
			t.Fatalf("register %d/%s: %v", r.uid, r.sid, err)
		}
	}

	reader, err := presence.NewReader(rdb, prefix)
	if err != nil {
		t.Fatalf("new reader: %v", err)
	}
	got, err := reader.Lookups(ctx, []int64{5001, 5002, 5003})
	if err != nil {
		t.Fatalf("lookups: %v", err)
	}
	// 5001 在 ga 上有两条连接,去重后只剩一个网关地址。
	if gws := got[5001]; len(gws) != 1 || gws[0] != "10.0.0.1:8080" {
		t.Fatalf("5001 = %v, want [10.0.0.1:8080]", gws)
	}
	if gws := got[5002]; len(gws) != 1 || gws[0] != "10.0.0.2:8080" {
		t.Fatalf("5002 = %v, want [10.0.0.2:8080]", gws)
	}
	// 离线的人不出现在结果里,而不是出现一个空切片。
	if _, ok := got[5003]; ok {
		t.Fatalf("5003 should be absent, got %v", got[5003])
	}
}
