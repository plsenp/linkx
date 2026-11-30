package conv

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type countingSource struct {
	mu    sync.Mutex
	calls map[string]int
	uids  map[string][]int64
	delay time.Duration
}

func newCountingSource() *countingSource {
	return &countingSource{calls: map[string]int{}, uids: map[string][]int64{}}
}

func (c *countingSource) set(conv string, uids []int64) {
	c.mu.Lock()
	c.uids[conv] = uids
	c.mu.Unlock()
}

func (c *countingSource) ActiveMembers(_ context.Context, conv string) ([]int64, error) {
	if c.delay > 0 {
		time.Sleep(c.delay)
	}
	c.mu.Lock()
	c.calls[conv]++
	uids := c.uids[conv]
	c.mu.Unlock()
	return uids, nil
}

func (c *countingSource) count(conv string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls[conv]
}

func TestCacheHitSkipsSource(t *testing.T) {
	src := newCountingSource()
	src.set("g:1", []int64{1, 2, 3})
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute})

	for i := 0; i < 5; i++ {
		got, err := c.ActiveMembers(context.Background(), "g:1")
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
		if len(got) != 3 {
			t.Fatalf("call %d: %v", i, got)
		}
	}
	if n := src.count("g:1"); n != 1 {
		t.Fatalf("查库 %d 次,期望 1", n)
	}
	if hits, misses, _ := c.Stats(); hits != 4 || misses != 1 {
		t.Fatalf("stats hits=%d misses=%d", hits, misses)
	}
}

// Invalidate 是这套缓存的正确性核心:退群事件到达后,下一次必须查库。
func TestInvalidateForcesReload(t *testing.T) {
	src := newCountingSource()
	src.set("g:1", []int64{1, 2, 3})
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute})

	if _, err := c.ActiveMembers(context.Background(), "g:1"); err != nil {
		t.Fatal(err)
	}
	// 模拟 2 号退群:库里变了,缓存还没失效时仍然返回旧的。
	src.set("g:1", []int64{1, 3})
	if got, _ := c.ActiveMembers(context.Background(), "g:1"); len(got) != 3 {
		t.Fatalf("失效前应当是旧的 3 个,得到 %v", got)
	}

	c.Invalidate("g:1")
	got, err := c.ActiveMembers(context.Background(), "g:1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("失效后应当是 2 个,得到 %v", got)
	}
	if n := src.count("g:1"); n != 2 {
		t.Fatalf("查库 %d 次,期望 2", n)
	}
}

// TTL 是兜底,不是主路径:事件丢了的时候它保证错误有界。
func TestTTLExpiry(t *testing.T) {
	src := newCountingSource()
	src.set("g:1", []int64{1})
	c := NewCachedMembers(src, CacheConfig{TTL: 30 * time.Millisecond})

	if _, err := c.ActiveMembers(context.Background(), "g:1"); err != nil {
		t.Fatal(err)
	}
	src.set("g:1", []int64{1, 2})
	time.Sleep(50 * time.Millisecond)

	got, err := c.ActiveMembers(context.Background(), "g:1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("TTL 之后应当重新查库,得到 %v", got)
	}
}

func TestEvictByEntryCount(t *testing.T) {
	src := newCountingSource()
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute, MaxEntries: 2})

	for _, id := range []string{"g:1", "g:2", "g:3"} {
		src.set(id, []int64{1})
		if _, err := c.ActiveMembers(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	if convs, _ := c.Size(); convs != 2 {
		t.Fatalf("条目数 = %d,期望 2", convs)
	}
	// 最老的 g:1 应当被淘汰。
	if _, err := c.ActiveMembers(context.Background(), "g:1"); err != nil {
		t.Fatal(err)
	}
	if n := src.count("g:1"); n != 2 {
		t.Fatalf("g:1 查库 %d 次,期望 2(被淘汰过)", n)
	}
}

// 条目数上限对超大群无效:100 个十万人的群只有 100 条,却是 800MB。
// uid 总数上限是那个缺口。
func TestEvictByUIDCount(t *testing.T) {
	src := newCountingSource()
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute, MaxEntries: 100, MaxUIDs: 250})

	bunch := make([]int64, 100)
	for i := range bunch {
		bunch[i] = int64(i + 1)
	}
	for _, id := range []string{"big:1", "big:2", "big:3"} {
		src.set(id, bunch)
		if _, err := c.ActiveMembers(context.Background(), id); err != nil {
			t.Fatal(err)
		}
	}
	convs, uids := c.Size()
	if uids > 250 {
		t.Fatalf("uid 总数 = %d,超过上限 250", uids)
	}
	if convs < 1 {
		t.Fatal("把当前这条自己淘汰了,缓存永远装不下大群")
	}
}

// 单个会话自己就超过 uid 上限时,不能死循环也不能什么都不缓存。
func TestOversizedEntryDoesNotLoop(t *testing.T) {
	src := newCountingSource()
	huge := make([]int64, 1000)
	for i := range huge {
		huge[i] = int64(i + 1)
	}
	src.set("g:huge", huge)
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute, MaxUIDs: 100})

	done := make(chan struct{})
	go func() {
		defer close(done)
		if _, err := c.ActiveMembers(context.Background(), "g:huge"); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("超限的条目把淘汰循环卡住了")
	}
}

// pusher 是单 goroutine 消费,但缓存不该依赖调用方的并发模型。
func TestConcurrentAccess(t *testing.T) {
	src := newCountingSource()
	for i := 0; i < 50; i++ {
		src.set(fmt.Sprintf("g:%d", i), []int64{1, 2, 3})
	}
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute, MaxEntries: 16})

	var wg sync.WaitGroup
	var errs atomic.Int64
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				conv := fmt.Sprintf("g:%d", (g*7+i)%50)
				if _, err := c.ActiveMembers(context.Background(), conv); err != nil {
					errs.Add(1)
				}
				if i%13 == 0 {
					c.Invalidate(conv)
				}
			}
		}(g)
	}
	wg.Wait()
	if errs.Load() != 0 {
		t.Fatalf("%d 次调用出错", errs.Load())
	}
}

// 查库期间另一个 goroutine 已经填好了缓存,不该重复写、也不该把新的覆盖成旧的。
func TestDoubleCheckedLoad(t *testing.T) {
	src := newCountingSource()
	src.set("g:1", []int64{1})
	src.delay = 20 * time.Millisecond
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute})

	var wg sync.WaitGroup
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := c.ActiveMembers(context.Background(), "g:1"); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if convs, uids := c.Size(); convs != 1 || uids != 1 {
		t.Fatalf("size = %d/%d", convs, uids)
	}
}

// TestInvalidateAllDropsRebalanceStaleEntries 验证 CV-03:rebalance(分区
// 被回收)后旧缓存必须失效。
//
// 缓存的一致性前提是「一个 conv 只被一个进程按序处理」;分区迁走再迁回
// 时旧实例仍持有旧成员表(最长 TTL 30s),窗口内会推给已退群的人 ——
// 这是一条信息泄露,不能用「TTL 会兜底」说服自己。
func TestInvalidateAllDropsRebalanceStaleEntries(t *testing.T) {
	src := newCountingSource()
	src.set("g:1", []int64{1, 2})
	src.set("g:2", []int64{3})
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute})
	ctx := context.Background()

	for _, conv := range []string{"g:1", "g:2"} {
		if _, err := c.ActiveMembers(ctx, conv); err != nil {
			t.Fatalf("warm %s: %v", conv, err)
		}
	}

	c.InvalidateAll()

	// 缓存清空后必须重新查源,而不是继续返回旧数据。
	for _, conv := range []string{"g:1", "g:2"} {
		if _, err := c.ActiveMembers(ctx, conv); err != nil {
			t.Fatalf("refetch %s: %v", conv, err)
		}
	}
	if n := src.count("g:1"); n != 2 {
		t.Fatalf("g:1 source calls = %d, want 2 (warm + refetch after rebalance)", n)
	}
	if convs, uids := c.Size(); convs != 2 || uids != 3 {
		t.Fatalf("size = %d convs / %d uids, want 2/3", convs, uids)
	}
}

// TestPutLockedReplacesOldEntry 验证覆盖写不会留下悬挂的 LRU 节点:
// 同一 conv 再次写入(缓存 miss 并发查库的防御路径)后,条目数与 uid 计数
// 必须仍然正确。
func TestPutLockedReplacesOldEntry(t *testing.T) {
	src := newCountingSource()
	c := NewCachedMembers(src, CacheConfig{TTL: time.Minute, MaxEntries: 10, MaxUIDs: 100})
	now := time.Now()

	c.mu.Lock()
	c.putLocked("g:1", []int64{1, 2, 3}, now)
	c.putLocked("g:1", []int64{9}, now) // 覆盖
	c.mu.Unlock()

	if convs, uids := c.Size(); convs != 1 || uids != 1 {
		t.Fatalf("size = %d convs / %d uids, want 1/1 (覆盖后不能重复计数)", convs, uids)
	}
	got, err := c.ActiveMembers(context.Background(), "g:1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got) != 1 || got[0] != 9 {
		t.Fatalf("members = %v, want [9]", got)
	}
}
