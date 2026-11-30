package presence

// 包内测试:需要真实 Redis(>= 7.4),与 presence_test.go 同一套约定。
//
//	REDIS_TEST_ADDR=127.0.0.1:56379 go test ./internal/presence/ -v
//
// 这些用例验证的是"续期与注销的交错"这类外部视角测不到的性质,所以放在
// 包内(要直接调 rewriteMissing / snapshot)。

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/rueidis"
)

func internalTestRegistry(t *testing.T) (*Registry, rueidis.Client) {
	t.Helper()
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		t.Skip("REDIS_TEST_ADDR 未设置,跳过 presence 包内集成测试")
	}
	rdb, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{addr}})
	if err != nil {
		t.Fatalf("connect redis %s: %v", addr, err)
	}
	t.Cleanup(rdb.Close)

	cfg := Config{
		Client:    rdb,
		Gateway:   "10.0.0.1:8080",
		TTL:       10 * time.Second,
		KeyPrefix: fmt.Sprintf("test:internal:%s:%d:", t.Name(), time.Now().UnixNano()),
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	reg, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return reg, rdb
}

// 续期的补写必须复查本地账本。
//
// 交错路径(refreshAll 里真实存在):一轮续期开始时取了 groups 快照,随后
// 连接关闭走 Unregister(untrack 删账本 + HDEL 删 field),本轮的
// rewriteMissing 才跑到 —— 此时若只看快照,就会把 (uid,sid) 重新 HSET 回
// Redis,一条已关闭的连接变成"幽灵在线",最长存活一个 TTL(90s)。
//
// 反向验证:把 rewriteMissing 里的 stillTracked 判断去掉,这个测试变红。
func TestRewriteMissingDoesNotResurrectUntracked(t *testing.T) {
	reg, _ := internalTestRegistry(t)
	ctx := context.Background()

	if err := reg.Register(ctx, 9101, "sid-a"); err != nil {
		t.Fatalf("register: %v", err)
	}
	// 模拟"续期快照已取到"。
	stale := reg.snapshot()[9101]
	if len(stale) != 1 || stale[0] != "sid-a" {
		t.Fatalf("snapshot = %v", stale)
	}
	// 快照之后、补写之前:连接关闭并注销。
	if err := reg.Unregister(ctx, 9101, "sid-a"); err != nil {
		t.Fatalf("unregister: %v", err)
	}
	reg.flushDeletes(ctx) // 批量删除由 Run 的 tick 执行,测试里显式刷一次

	if err := reg.rewriteMissing(ctx, map[int64][]string{9101: stale}); err != nil {
		t.Fatalf("rewriteMissing: %v", err)
	}

	gws, err := reg.Lookup(ctx, 9101)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if len(gws) != 0 {
		t.Fatalf("rewriteMissing resurrected an unregistered session: %v", gws)
	}
}

// 批量续期要跨多批正确工作:所有 field 的 TTL 都被推后,没有被漏掉的那一批。
//
// 用 > refreshBatchSize 个 uid 覆盖分批边界,否则"批量"这条路径只跑一批,
// 分批取模写错(比如 off-by-one 漏掉最后一批)测不出来。
func TestRefreshRoundCoversAllBatches(t *testing.T) {
	reg, rdb := internalTestRegistry(t)
	ctx := context.Background()

	const n = refreshBatchSize + 17
	for i := 0; i < n; i++ {
		uid := int64(20000 + i)
		if err := reg.Register(ctx, uid, "sid-"+strconv.Itoa(i)); err != nil {
			t.Fatalf("register %d: %v", uid, err)
		}
	}

	// 等 3 秒让 TTL 掉到 10s-3s=7s 左右,再续期;之后应回到接近 10s。
	time.Sleep(3 * time.Second)
	processed := reg.RefreshOnce(ctx)
	if processed != n {
		t.Fatalf("processed = %d, want %d", processed, n)
	}

	for i := 0; i < n; i++ {
		uid := int64(20000 + i)
		key := reg.key(uid)
		field := "sid-" + strconv.Itoa(i)
		ttls, err := rdb.Do(ctx, rdb.B().Httl().Key(key).Fields().Numfields(1).Field(field).Build()).AsIntSlice()
		if err != nil {
			t.Fatalf("httl uid=%d: %v", uid, err)
		}
		if len(ttls) != 1 || ttls[0] < 8 {
			t.Fatalf("uid %d field %q TTL = %v, want >= 8s(续期覆盖到每个 uid)", uid, field, ttls)
		}
	}
}

// 批量路径的补写:一批里多个 uid 的 field 同时丢失,必须全部补回来。
func TestRefreshRoundRepairsAcrossBatch(t *testing.T) {
	reg, rdb := internalTestRegistry(t)
	ctx := context.Background()

	uids := []int64{21001, 21002, 21003}
	for _, uid := range uids {
		if err := reg.Register(ctx, uid, "sid-a"); err != nil {
			t.Fatalf("register %d: %v", uid, err)
		}
	}
	// 模拟 Redis 侧数据整体丢失(重启/驱逐)。
	for _, uid := range uids {
		if err := rdb.Do(ctx, rdb.B().Del().Key(reg.key(uid)).Build()).Error(); err != nil {
			t.Fatalf("del %d: %v", uid, err)
		}
	}

	if got := reg.RefreshOnce(ctx); got != len(uids) {
		t.Fatalf("processed = %d, want %d", got, len(uids))
	}
	for _, uid := range uids {
		gws, err := reg.Lookup(ctx, uid)
		if err != nil {
			t.Fatalf("lookup %d: %v", uid, err)
		}
		if len(gws) != 1 {
			t.Fatalf("uid %d not repaired: %v", uid, gws)
		}
	}
}
