package pusher

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/seqmsg"
)

// 这些用例守的是一条实现约束:推送失败后的重试必须作用于内存里的同一批。
// franz-go 的 poll 位置在拉取时已推进,「不提交 + 重新 poll」不会重拉旧批,
// 而后续批次的提交会越过失败批的恢复点。
//
// fake 只替换 GroupMembers:Deliver 的 error 全部来自「算谁该收」这一步,
// 让它失败再走成功,就能在真实代码路径上观察重试,不需要 Kafka。

type flakyMembers struct {
	failures int64 // 前 N 次返回错误;-1 表示永远失败
	calls    atomic.Int64
}

func (f *flakyMembers) ActiveMembers(ctx context.Context, conv string) ([]int64, error) {
	n := f.calls.Add(1)
	if f.failures < 0 || n <= f.failures {
		return nil, errors.New("pg is down")
	}
	// 空群是合法的成功路径:不查在线、不推送,presence/client 留 nil 即可。
	return nil, nil
}

func newTestConsumer(members GroupMembers, budget time.Duration) *Consumer {
	return &Consumer{
		fan: &Fanout{
			members: members,
			cfg:     Config{RetryBudget: budget, RouteTimeout: time.Second},
			log:     testLogger(),
		},
		log: testLogger(),
	}
}

func TestDeliverWithBudgetRetriesSameBatch(t *testing.T) {
	members := &flakyMembers{failures: 2}
	c := newTestConsumer(members, 5*time.Second)
	msgs := []seqmsg.Message{{Conv: "g:1", Seq: 1, Sender: 1001}}

	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("expected the batch to finish, not shutdown")
	}
	if got := members.calls.Load(); got != 3 {
		t.Fatalf("expected 3 attempts (2 failures + 1 success), got %d", got)
	}
	if got := c.fan.c.Dead.Load(); got != 0 {
		t.Fatalf("a batch that eventually succeeded must not be counted as dead, got %d", got)
	}
}

func TestDeliverWithBudgetGivesUpAfterBudget(t *testing.T) {
	members := &flakyMembers{failures: -1}
	// 第一次退避 100ms 后重试;第二次退避 200ms 会超过 150ms 预算 → 放弃。
	c := newTestConsumer(members, 150*time.Millisecond)
	msgs := []seqmsg.Message{{Conv: "g:1", Seq: 1, Sender: 1001}}

	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("giving up must still commit the batch, not shutdown")
	}
	if got := members.calls.Load(); got != 2 {
		t.Fatalf("expected 2 attempts before giving up, got %d", got)
	}
	if got := c.fan.c.Dead.Load(); got != int64(len(msgs)) {
		t.Fatalf("expected %d dead messages, got %d", len(msgs), got)
	}
}

func TestDeliverWithBudgetStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	members := &cancelOnSecondCall{flakyMembers: flakyMembers{failures: -1}, cancel: cancel}
	c := newTestConsumer(members, 5*time.Second)
	msgs := []seqmsg.Message{{Conv: "g:1", Seq: 1, Sender: 1001}}

	if c.deliverWithBudget(ctx, msgs) {
		t.Fatal("shutdown must not commit the unfinished batch")
	}
	if got := members.calls.Load(); got != 2 {
		t.Fatalf("expected 2 attempts before cancellation, got %d", got)
	}
	if got := c.fan.c.Dead.Load(); got != 0 {
		t.Fatalf("a shutdown batch is not a dead batch, got %d", got)
	}
}

type cancelOnSecondCall struct {
	flakyMembers
	cancel context.CancelFunc
}

func (c *cancelOnSecondCall) ActiveMembers(ctx context.Context, conv string) ([]int64, error) {
	if c.calls.Add(1) == 2 {
		c.cancel()
	}
	return nil, errors.New("pg is down")
}

// TestDeliverWithBudgetStopsOnPushBudget 验证 push 预算:路由持续失败时,
// 超过 push 预算就放弃并提交,不再按 retry 预算无限重试。
func TestDeliverWithBudgetStopsOnPushBudget(t *testing.T) {
	members := &flakyMembers{failures: -1}
	c := newTestConsumer(members, 5*time.Second) // retry 预算很大,不能生效
	c.fan.cfg.PushBudget = 50 * time.Millisecond
	msgs := []seqmsg.Message{{Conv: "g:1", Seq: 1, Sender: 1001}}

	start := time.Now()
	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("push budget exhaustion must commit the batch, not shutdown")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("took %s, push budget did not apply", elapsed)
	}
	if got := c.fan.c.BudgetExhausted.Load(); got != int64(len(msgs)) {
		t.Fatalf("BudgetExhausted = %d, want %d", got, len(msgs))
	}
	// 它不是「路由重试预算耗尽」,不能计入 Dead。
	if got := c.fan.c.Dead.Load(); got != 0 {
		t.Fatalf("Dead = %d, want 0 (budget exhaustion is not a dead batch)", got)
	}
}

// slowClient 模拟黑洞网关:Push 一直等 ctx 取消。
type slowClient struct{ delay time.Duration }

func (s *slowClient) Push(ctx context.Context, _ string, _ seqmsg.Message, _ []int64) (Result, error) {
	select {
	case <-time.After(s.delay):
		return Result{}, nil
	case <-ctx.Done():
		return Result{}, ctx.Err()
	}
}

// TestPushBudgetCancelsSlowGateway 验证 push 阶段的总预算真的传到了
// 网关 RPC:一个黑洞网关不能把一批消息的推送拖成「每条 × PushTimeout」。
func TestPushBudgetCancelsSlowGateway(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2, 3}}}
	pres := &fakePresence{byUID: map[int64][]string{1: {"gw1"}, 2: {"gw1"}, 3: {"gw1"}}}
	cli := &slowClient{delay: time.Minute}
	f, err := NewFanout(mem, pres, cli, Config{
		PushTimeout:  30 * time.Second, // 单条上限很大,只能靠总预算止损
		RouteTimeout: time.Second,
		PushBudget:   100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	c := &Consumer{fan: f, log: testLogger()}
	msgs := []seqmsg.Message{
		{Conv: "g:1", Seq: 1, Sender: 1},
		{Conv: "g:1", Seq: 2, Sender: 1},
		{Conv: "g:1", Seq: 3, Sender: 1},
	}

	start := time.Now()
	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("budget exhaustion must commit the batch, not shutdown")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("took %s, push budget did not reach the gateway RPC", elapsed)
	}
	if got := f.c.BudgetExhausted.Load(); got != int64(len(msgs)) {
		t.Fatalf("BudgetExhausted = %d, want %d", got, len(msgs))
	}
}

// perConvMembers 按会话注入失败:模拟「前半批成功、后半批路由失败」。
type perConvMembers struct {
	mu    sync.Mutex
	calls map[string]int
	fail  map[string]int
}

func newPerConvMembers() *perConvMembers {
	return &perConvMembers{calls: map[string]int{}, fail: map[string]int{}}
}

func (f *perConvMembers) ActiveMembers(_ context.Context, conv string) ([]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[conv]++
	if f.fail[conv] > 0 {
		f.fail[conv]--
		return nil, errors.New("pg is down")
	}
	return nil, nil // 空群:不查在线、不推送,但「算收件人」这一步算成功
}

func (f *perConvMembers) callCount(conv string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[conv]
}

// TestDeliverWithBudgetRetriesOnlyRemaining 验证 PU-02:一个 fetch 含多个
// conv 时,后半批路由失败只重试剩余子批,前半批已成功的 conv 不能被再推
// 一遍(重试预算 2m 内约 20 次重复推送)。
func TestDeliverWithBudgetRetriesOnlyRemaining(t *testing.T) {
	members := newPerConvMembers()
	members.fail["g:2"] = 1 // 第二次尝试成功
	c := newTestConsumer(members, 5*time.Second)
	msgs := []seqmsg.Message{
		{Conv: "g:1", Seq: 1, Sender: 1001},
		{Conv: "g:2", Seq: 1, Sender: 1002}, // 第一次失败
		{Conv: "g:3", Seq: 1, Sender: 1003},
	}

	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("expected the batch to finish")
	}
	if got := members.callCount("g:1"); got != 1 {
		t.Fatalf("g:1 收件人查询 %d 次, want 1(已成功的子批不能被重试)", got)
	}
	if got := members.callCount("g:2"); got != 2 {
		t.Fatalf("g:2 收件人查询 %d 次, want 2(失败一次 + 重试一次)", got)
	}
	if got := members.callCount("g:3"); got != 1 {
		t.Fatalf("g:3 收件人查询 %d 次, want 1", got)
	}
	if got := c.fan.c.Dead.Load(); got != 0 {
		t.Fatalf("Dead = %d, want 0(重试后成功)", got)
	}
}

// slowMembers 给成员查询加延迟:用来证明不同会话的组是并行处理的。
type slowMembers struct {
	byID  map[string][]int64
	delay time.Duration

	mu    sync.Mutex
	calls int
}

func (m *slowMembers) ActiveMembers(ctx context.Context, conv string) ([]int64, error) {
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()
	select {
	case <-time.After(m.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return m.byID[conv], nil
}

// TestProcessGroupsRunInParallel 验证不同会话的组真的并行:三组的成员查询
// 各延迟 60ms,串行要 180ms,并行应在 ~60-100ms 内完成。
func TestProcessGroupsRunInParallel(t *testing.T) {
	mem := &slowMembers{
		byID:  map[string][]int64{"g:A": {1}, "g:B": {2}, "g:C": {3}},
		delay: 60 * time.Millisecond,
	}
	pres := &fakePresence{byUID: map[int64][]string{
		1: {"gw:9091"}, 2: {"gw:9091"}, 3: {"gw:9091"},
	}}
	cli := &fakeClient{}
	c := &Consumer{fan: newFanout(t, mem, pres, cli, testConfig()), log: testLogger()}
	msgs := []seqmsg.Message{
		{Conv: "g:A", Seq: 1, Sender: 1},
		{Conv: "g:B", Seq: 1, Sender: 2},
		{Conv: "g:C", Seq: 1, Sender: 3},
	}

	start := time.Now()
	if _, err := c.processMessages(context.Background(), msgs); err != nil {
		t.Fatalf("process: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 150*time.Millisecond {
		t.Fatalf("三组耗时 %s, 看起来是串行(每条 60ms)", elapsed)
	}
}

// failFirstMembers 只让指定会话的第一次查询失败,用于验证重试只作用于
// 失败的组,已成功的组不会重复处理。
type failFirstMembers struct {
	failConv string

	mu    sync.Mutex
	calls map[string]int
}

func newFailFirstMembers(conv string) *failFirstMembers {
	return &failFirstMembers{failConv: conv, calls: map[string]int{}}
}

func (m *failFirstMembers) ActiveMembers(_ context.Context, conv string) ([]int64, error) {
	m.mu.Lock()
	m.calls[conv]++
	n := m.calls[conv]
	m.mu.Unlock()
	if conv == m.failConv && n == 1 {
		return nil, errors.New("pg is down")
	}
	return nil, nil // 空群:不推送,也不需要 presence/client
}

func (m *failFirstMembers) count(conv string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[conv]
}

// TestDeliverWithBudgetRetriesOnlyFailedGroups 验证重试单位是「失败的组」:
// 组间并行后完成顺序不定,若按前缀切片重试会把已成功的组再推一遍。
func TestDeliverWithBudgetRetriesOnlyFailedGroups(t *testing.T) {
	mem := newFailFirstMembers("g:bad")
	c := newTestConsumer(mem, 5*time.Second)
	msgs := []seqmsg.Message{
		{Conv: "g:bad", Seq: 1, Sender: 1},
		{Conv: "g:good", Seq: 1, Sender: 2},
	}

	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("expected the batch to finish, not shutdown")
	}
	if got := mem.count("g:bad"); got != 2 {
		t.Fatalf("失败会话查询 %d 次, want 2(失败一次 + 重试一次)", got)
	}
	if got := mem.count("g:good"); got != 1 {
		t.Fatalf("成功会话查询 %d 次, want 1(不能重复处理)", got)
	}
	if got := c.fan.c.Dead.Load(); got != 0 {
		t.Fatalf("最终成功的批次不应计 dead, got %d", got)
	}
}
