package conv_test

// 同步投递的集成测试:验证状态变更在接口返回前就把事件推进了 raw。
//
// 这条性质没有单测的替代品。它依赖「事务提交 → 立刻查未投递 → 投递 →
// 标记 sent」四步的真实时序,把其中任何一步换成 fake,测到的都只是 fake。

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/ingress"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// recordingDeliverer 记录每次投递,并可按调用次数注入失败。
type recordingDeliverer struct {
	mu    sync.Mutex
	calls []deliver.Outbound
	failN int // 前 N 次失败;0 表示一直成功
}

func (r *recordingDeliverer) Send(_ context.Context, m deliver.Outbound) (deliver.Result, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, m)
	if r.failN > 0 {
		r.failN--
		return deliver.Result{}, errors.New("kafka unreachable")
	}
	return deliver.Result{Seq: int64(len(r.calls))}, nil
}

// setFail 让接下来的 n 次投递失败。测试串行调用,但 failN 由 Send 在锁内读,
// 这里也必须加锁 —— 否则 -race 会报。
func (r *recordingDeliverer) setFail(n int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failN = n
}

func (r *recordingDeliverer) calls_() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func (r *recordingDeliverer) snapshot() []deliver.Outbound {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]deliver.Outbound(nil), r.calls...)
}

// newSyncHarness 的 Service 接了 relay,和 cmd/core 的装配一致。
// relay 不 Run:定时扫描在测试里不该干扰同步路径的断言。
func newSyncHarness(t *testing.T) (harness, *conv.Relay, *recordingDeliverer) {
	t.Helper()
	pool := testPool(t)
	resetSchema(t, pool)
	st := conv.NewStore(pool)
	d := &recordingDeliverer{}
	relay := conv.NewRelay(conv.RelayConfig{
		Store:    st,
		Deliver:  d,
		Interval: time.Hour,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	h := harness{
		pool: pool,
		st:   st,
		r:    ingress.NewRules(ingress.RulesConfig{Status: st}),
		svc: conv.NewService(conv.ServiceConfig{
			Store:  st,
			Pusher: relay,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		}),
	}
	return h, relay, d
}

// AddMember 返回时,事件必须已经在 deliverer 里走了一遍,outbox 也已标记。
//
// 如果退化成纯异步(Service 里不调 pushEvents),这个断言会立刻失败:
// 没有任何人在测试期间调用 relay 的扫描。
func TestStateChangePushesEventBeforeReturn(t *testing.T) {
	h, _, d := newSyncHarness(t)
	ctx := context.Background()

	if _, err := h.svc.CreateConv(ctx, &convv1.CreateConvRequest{
		ConvId: "g:sync", OwnerUid: 7001,
	}); err != nil {
		t.Fatalf("create conv: %v", err)
	}
	// 建群不写事件(组里只有 owner,没有别人的时间线要通知)。
	if n := len(d.snapshot()); n != 0 {
		t.Fatalf("create conv delivered %d events, want 0", n)
	}

	if _, err := h.svc.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: "g:sync", ActorUid: 7001, Uid: 7002,
	}); err != nil {
		t.Fatalf("add member: %v", err)
	}

	calls := d.snapshot()
	if len(calls) != 1 {
		t.Fatalf("delivered %d events before returning, want 1", len(calls))
	}
	if calls[0].Kind != deliver.KindConvEvent {
		t.Fatalf("kind = %q, want %q", calls[0].Kind, deliver.KindConvEvent)
	}
	if calls[0].Conv != "g:sync" {
		t.Fatalf("conv = %q", calls[0].Conv)
	}

	// outbox 那条记录必须已经 sent,否则「投了但没标记」会让 relay 再投一次。
	var sent int64
	var attempts int32
	if err := h.pool.QueryRow(ctx,
		`SELECT sent_ts, attempts FROM conv_outbox WHERE conv_id = 'g:sync'`).
		Scan(&sent, &attempts); err != nil {
		t.Fatalf("load outbox: %v", err)
	}
	if sent == 0 {
		t.Fatal("outbox row still unsent after AddMember returned")
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

// 投递失败不能让操作失败:状态已经提交,回滚不了。
// 失败的记录留在 outbox,由 relay 的定时扫描接手。
func TestSyncPushFailureDoesNotFailOperation(t *testing.T) {
	h, relay, d := newSyncHarness(t)
	ctx := context.Background()
	d.setFail(1) // 第一次投递失败

	if _, err := h.svc.CreateConv(ctx, &convv1.CreateConvRequest{
		ConvId: "g:fail", OwnerUid: 7101,
	}); err != nil {
		t.Fatalf("create conv: %v", err)
	}
	// 关键断言:投递失败,但 AddMember 仍然成功返回。
	if _, err := h.svc.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: "g:fail", ActorUid: 7101, Uid: 7102,
	}); err != nil {
		t.Fatalf("add member must succeed even when delivery fails, got %v", err)
	}

	// 状态确实变了 —— 这是「不能因为投递失败就回滚」的另一面。
	if err := h.send(t, 7102, "g:fail"); err != nil {
		t.Fatalf("member added but validation rejects: %v", err)
	}

	var sent int64
	if err := h.pool.QueryRow(ctx,
		`SELECT sent_ts FROM conv_outbox WHERE conv_id = 'g:fail'`).Scan(&sent); err != nil {
		t.Fatalf("load outbox: %v", err)
	}
	if sent != 0 {
		t.Fatal("failed delivery was marked sent")
	}

	// relay 的定时扫描兜底。
	if n := relay.DrainOnce(ctx); n != 1 {
		t.Fatalf("relay drained %d, want 1", n)
	}
	if got := d.snapshot(); len(got) != 2 || got[0].Cmid != got[1].Cmid {
		t.Fatalf("retry should reuse the same cmid, got %d calls", len(got))
	}
}

// 同步投递推的是「该会话全部未投递」,不是刚写的那一条。
//
// 上一次失败留下的旧事件必须先于这次的新事件进 raw,否则时间线还是反的 ——
// 这正是这次改动要解决的问题,只是换了个触发方式。
func TestSyncPushClearsBacklogInOrder(t *testing.T) {
	h, _, d := newSyncHarness(t)
	ctx := context.Background()

	if _, err := h.svc.CreateConv(ctx, &convv1.CreateConvRequest{
		ConvId: "g:backlog", OwnerUid: 7201,
	}); err != nil {
		t.Fatalf("create conv: %v", err)
	}

	// 投递全部失败:两条事件堆在 outbox 里。
	//
	// 注意第二次 AddMember 会尝试投两条(它推的是该会话所有未投递),
	// 所以这里的尝试次数不是 2 —— 那正是补偿逻辑在起作用。
	d.setFail(100)
	if _, err := h.svc.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: "g:backlog", ActorUid: 7201, Uid: 7202,
	}); err != nil {
		t.Fatalf("add 7202: %v", err)
	}
	if _, err := h.svc.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: "g:backlog", ActorUid: 7201, Uid: 7203,
	}); err != nil {
		t.Fatalf("add 7203: %v", err)
	}
	failedAttempts := d.calls_()
	if failedAttempts < 2 {
		t.Fatalf("only %d delivery attempts while failing, want >= 2", failedAttempts)
	}

	// 恢复后第三次操作:它必须把积压的两条一起补上,且按 outbox id 升序。
	d.setFail(0)
	if _, err := h.svc.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: "g:backlog", ActorUid: 7201, Uid: 7204,
	}); err != nil {
		t.Fatalf("add 7204: %v", err)
	}

	var pending int
	if err := h.pool.QueryRow(ctx,
		`SELECT count(*) FROM conv_outbox WHERE conv_id = 'g:backlog' AND sent_ts = 0`).
		Scan(&pending); err != nil {
		t.Fatalf("count pending: %v", err)
	}
	if pending != 0 {
		t.Fatalf("%d outbox rows still pending after a successful sync push", pending)
	}

	// 失败期间之后的投递应该覆盖全部三条,且 cmid 升序。
	got := d.snapshot()[failedAttempts:]
	if len(got) != 3 {
		t.Fatalf("cleared %d backlog events, want 3", len(got))
	}
	for i := 1; i < len(got); i++ {
		if got[i-1].Cmid >= got[i].Cmid {
			t.Fatalf("backlog order = %q then %q, want ascending by outbox id",
				got[i-1].Cmid, got[i].Cmid)
		}
	}
}
