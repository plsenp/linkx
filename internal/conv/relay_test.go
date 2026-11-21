package conv_test

import (
	"cmp"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/deliver"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// fakeOutbox 是内存版的 outbox。重试与幂等的验证不需要 PG。
type fakeOutbox struct {
	mu      sync.Mutex
	rows    []conv.OutboxRow
	sent    map[int64]int64
	sentSeq map[int64]int64
	failed  map[int64]string

	loadErr error
}

func newFakeOutbox(rows ...conv.OutboxRow) *fakeOutbox {
	return &fakeOutbox{
		rows:    rows,
		sent:    make(map[int64]int64),
		sentSeq: make(map[int64]int64),
		failed:  make(map[int64]string),
	}
}

func (f *fakeOutbox) LoadUnsentOutbox(_ context.Context, batch int32) ([]conv.OutboxRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	var out []conv.OutboxRow
	for _, r := range f.rows {
		if _, ok := f.sent[r.ID]; ok {
			continue
		}
		out = append(out, r)
		if len(out) >= int(batch) {
			break
		}
	}
	return out, nil
}

func (f *fakeOutbox) LoadUnsentOutboxByConv(_ context.Context, convID string, batch int32) ([]conv.OutboxRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	var out []conv.OutboxRow
	for _, r := range f.rows {
		if r.ConvID != convID {
			continue
		}
		if _, ok := f.sent[r.ID]; ok {
			continue
		}
		out = append(out, r)
	}
	// 与真实 SQL 的 ORDER BY id 对齐:升序是接口契约的一部分,
	// 不只是实现细节 —— 顺序错了,同步投递修正时间线的作用就没了。
	slices.SortFunc(out, func(a, b conv.OutboxRow) int { return cmp.Compare(a.ID, b.ID) })
	if len(out) > int(batch) {
		out = out[:batch]
	}
	return out, nil
}

func (f *fakeOutbox) MarkOutboxSent(_ context.Context, id int64, sentMS int64, seq int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sent[id]; ok {
		return false, nil
	}
	f.sent[id] = sentMS
	f.sentSeq[id] = seq
	return true, nil
}

func (f *fakeOutbox) MarkOutboxFailed(_ context.Context, id int64, reason string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed[id] = reason
	return nil
}

func (f *fakeOutbox) PruneOutbox(context.Context, int64) (int64, error) { return 0, nil }

// fakeDeliverer 记录每次投递,并可按调用次数注入失败。
type fakeDeliverer struct {
	mu    sync.Mutex
	calls []deliver.Outbound
	failN int // 前 N 次失败;0 表示一直成功
	err   error
}

func (f *fakeDeliverer) Send(_ context.Context, m deliver.Outbound) (deliver.Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, m)
	if f.failN > 0 {
		f.failN--
		if f.err != nil {
			return deliver.Result{}, f.err
		}
		return deliver.Result{}, errors.New("deliver failed")
	}
	return deliver.Result{Seq: int64(len(f.calls))}, nil
}

// stuckDeliverer 一直阻塞到 ctx 取消:模拟 sequencer 挂掉后 Send 等不到 seq 回复。
type stuckDeliverer struct {
	mu    sync.Mutex
	calls int
}

func (s *stuckDeliverer) Send(ctx context.Context, _ deliver.Outbound) (deliver.Result, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	<-ctx.Done()
	return deliver.Result{}, ctx.Err()
}

func (s *stuckDeliverer) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func eventPayload(t *testing.T, e *convv1.ConvEvent) []byte {
	t.Helper()
	b, err := proto.Marshal(e)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func newRelay(ob conv.OutboxStore, d conv.Deliverer) *conv.Relay {
	return conv.NewRelay(conv.RelayConfig{
		Store:   ob,
		Deliver: d,
		// 单测只调 DrainOnce,间隔不会被用到;给一个非零值避免零值分支。
		Interval: 1,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestRelayDeliversAndMarks(t *testing.T) {
	evt := &convv1.ConvEvent{
		Type:      convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_LEFT,
		ConvId:    "g:1",
		ActorUid:  1001,
		TargetUid: 1001,
		AtMs:      1_700_000_000_000,
	}
	ob := newFakeOutbox(conv.OutboxRow{
		ID: 7, ConvID: "g:1", Kind: int16(evt.Type), Payload: eventPayload(t, evt),
	})
	d := &fakeDeliverer{}
	r := newRelay(ob, d)

	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("drained %d, want 1", n)
	}
	if len(d.calls) != 1 {
		t.Fatalf("delivered %d times, want 1", len(d.calls))
	}

	got := d.calls[0]
	if got.Kind != deliver.KindConvEvent {
		t.Fatalf("kind = %q, want %q", got.Kind, deliver.KindConvEvent)
	}
	if got.Conv != "g:1" {
		t.Fatalf("conv = %q", got.Conv)
	}
	// cmid 由 outbox id 派生 —— 这是重投幂等的全部依据。
	if want := conv.EventCmid(7); got.Cmid != want {
		t.Fatalf("cmid = %q, want %q", got.Cmid, want)
	}
	// sender 是事件的发起者,不是固定值:客户端会用它渲染「X 退群」。
	if got.Sender != "1001" {
		t.Fatalf("sender = %q, want 1001", got.Sender)
	}
	if _, ok := ob.sent[7]; !ok {
		t.Fatal("row was not marked sent")
	}

	// 已投递的不该再被取出来。
	if n := r.DrainOnce(context.Background()); n != 0 {
		t.Fatalf("second drain = %d, want 0", n)
	}
}

// 投递失败不能标记成功,下一轮必须重试。
func TestRelayRetriesAfterFailure(t *testing.T) {
	evt := &convv1.ConvEvent{Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, ConvId: "g:2", ActorUid: 1, TargetUid: 2}
	ob := newFakeOutbox(conv.OutboxRow{ID: 9, ConvID: "g:2", Payload: eventPayload(t, evt)})
	d := &fakeDeliverer{failN: 1}
	r := newRelay(ob, d)

	if _, ok := ob.sent[9]; ok {
		t.Fatal("precondition: row already sent")
	}
	r.DrainOnce(context.Background())
	if _, ok := ob.sent[9]; ok {
		t.Fatal("failed delivery was marked sent")
	}
	if _, ok := ob.failed[9]; !ok {
		t.Fatal("failure was not recorded")
	}

	// 第二次成功。
	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("retry drained %d, want 1", n)
	}
	if _, ok := ob.sent[9]; !ok {
		t.Fatal("row not marked sent after successful retry")
	}
	// 两次投递用的 cmid 必须相同,否则重试会变成两条消息。
	if len(d.calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(d.calls))
	}
	if d.calls[0].Cmid != d.calls[1].Cmid {
		t.Fatalf("retry used a different cmid: %q vs %q", d.calls[0].Cmid, d.calls[1].Cmid)
	}
}

func TestRelayEmptyQueue(t *testing.T) {
	d := &fakeDeliverer{}
	r := newRelay(newFakeOutbox(), d)
	if n := r.DrainOnce(context.Background()); n != 0 {
		t.Fatalf("drained %d on empty queue", n)
	}
	if len(d.calls) != 0 {
		t.Fatal("delivered something from an empty queue")
	}
}

// payload 解不开时不能反复重试(永远失败),但也不能丢掉 —— 标记失败,
// 让 attempts 涨上去被运维发现。
func TestRelayUndecodablePayload(t *testing.T) {
	ob := newFakeOutbox(conv.OutboxRow{ID: 11, ConvID: "g:3", Payload: []byte{0xff, 0xff, 0xff}})
	d := &fakeDeliverer{}
	r := newRelay(ob, d)

	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("drained %d, want 1", n)
	}
	if len(d.calls) != 0 {
		t.Fatal("undecodable payload was delivered")
	}
	if _, ok := ob.failed[11]; !ok {
		t.Fatal("undecodable payload was not recorded as failure")
	}
}

// EventCmid 必须是纯函数:同一 id 在任何时候都得到同一个值,
// 重启、换实例都不能变。
func TestEventCmidStable(t *testing.T) {
	if a, b := conv.EventCmid(42), conv.EventCmid(42); a != b {
		t.Fatalf("EventCmid not stable: %q vs %q", a, b)
	}
	if conv.EventCmid(42) == conv.EventCmid(43) {
		t.Fatal("different ids produced the same cmid")
	}
}

// DeliverPending 只碰指定会话,并按 id 升序投递。
//
// 「同会话按 id 升序」是同步投递能修正顺序错位的全部依据:上一次投递失败
// 留下的旧事件必须先于这次的新事件进入时间线,否则时间线还是反的。
func TestDeliverPendingScopedAndOrdered(t *testing.T) {
	mk := func(id int64, convID string, actor int64) conv.OutboxRow {
		evt := &convv1.ConvEvent{
			Type:      convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED,
			ConvId:    convID,
			ActorUid:  actor,
			TargetUid: actor,
		}
		return conv.OutboxRow{ID: id, ConvID: convID, Payload: eventPayload(t, evt)}
	}
	// 故意乱序放入,验证的是「按 id 投」而不是「按插入顺序投」。
	ob := newFakeOutbox(
		mk(12, "g:a", 2),
		mk(5, "g:b", 9),
		mk(11, "g:a", 1),
	)
	d := &fakeDeliverer{}
	r := newRelay(ob, d)

	if n := r.DeliverPending(context.Background(), "g:a"); n != 2 {
		t.Fatalf("delivered %d, want 2", n)
	}
	if len(d.calls) != 2 {
		t.Fatalf("calls = %d, want 2", len(d.calls))
	}
	if d.calls[0].Cmid != conv.EventCmid(11) || d.calls[1].Cmid != conv.EventCmid(12) {
		t.Fatalf("order = %q,%q, want evt-11,evt-12", d.calls[0].Cmid, d.calls[1].Cmid)
	}
	if d.calls[0].Conv != "g:a" || d.calls[1].Conv != "g:a" {
		t.Fatalf("delivered another conversation: %q,%q", d.calls[0].Conv, d.calls[1].Conv)
	}
	// g:b 的记录不该被动。
	if _, ok := ob.sent[5]; ok {
		t.Fatal("DeliverPending touched another conversation")
	}

	// 再调一次什么都不投:记录已经标记成功。
	if n := r.DeliverPending(context.Background(), "g:a"); n != 0 {
		t.Fatalf("second call delivered %d, want 0", n)
	}
}

// 同步投递失败时记录保持未投递,让 relay 的定时扫描接走。
func TestDeliverPendingLeavesFailureForRelay(t *testing.T) {
	evt := &convv1.ConvEvent{
		Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_LEFT, ConvId: "g:c", ActorUid: 3, TargetUid: 3,
	}
	ob := newFakeOutbox(conv.OutboxRow{ID: 21, ConvID: "g:c", Payload: eventPayload(t, evt)})
	d := &fakeDeliverer{failN: 1}
	r := newRelay(ob, d)

	if n := r.DeliverPending(context.Background(), "g:c"); n != 1 {
		t.Fatalf("attempted %d, want 1", n)
	}
	if _, ok := ob.sent[21]; ok {
		t.Fatal("failed sync delivery was marked sent")
	}
	// 定时扫描接手。
	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("relay drained %d, want 1", n)
	}
	if _, ok := ob.sent[21]; !ok {
		t.Fatal("relay did not pick up the record left by sync delivery")
	}
	if d.calls[0].Cmid != d.calls[1].Cmid {
		t.Fatalf("redelivery changed cmid: %q vs %q", d.calls[0].Cmid, d.calls[1].Cmid)
	}
}

// 单条投递卡住(seq 回复丢失)时,relay 必须按 DeliverTimeout 放弃本轮,
// 不能永久停在第一条上 —— 那会让所有会话的事件都不再投递。
func TestRelayStopsPassOnStuckDeliver(t *testing.T) {
	mk := func(id int64) conv.OutboxRow {
		evt := &convv1.ConvEvent{
			Type:   convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED,
			ConvId: "g:stuck", ActorUid: 1, TargetUid: 2,
		}
		return conv.OutboxRow{ID: id, ConvID: "g:stuck", Payload: eventPayload(t, evt)}
	}
	ob := newFakeOutbox(mk(31), mk(32))
	d := &stuckDeliverer{}
	r := conv.NewRelay(conv.RelayConfig{
		Store:          ob,
		Deliver:        d,
		Interval:       1,
		DeliverTimeout: 30 * time.Millisecond,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	start := time.Now()
	n := r.DrainOnce(context.Background())
	elapsed := time.Since(start)

	if n != 1 {
		t.Fatalf("drained %d, want 1 (stop after first stuck delivery)", n)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("DrainOnce took %s, deliver timeout did not apply", elapsed)
	}
	if _, ok := ob.sent[31]; ok {
		t.Fatal("stuck delivery was marked sent")
	}
	if _, ok := ob.failed[31]; !ok {
		t.Fatal("stuck delivery was not recorded as failure")
	}
	// 第一条卡住后不该继续试第二条:否则一轮的时间 = 记录数 × 超时。
	if d.count() != 1 {
		t.Fatalf("delivery attempted %d times, want 1", d.count())
	}
}

// 永久失败(解不开的 payload)不能堵住后面的记录:标记后继续。
func TestRelayContinuesAfterPermanentFailure(t *testing.T) {
	evt := &convv1.ConvEvent{
		Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_LEFT, ConvId: "g:poison", ActorUid: 3, TargetUid: 3,
	}
	ob := newFakeOutbox(
		conv.OutboxRow{ID: 41, ConvID: "g:poison", Payload: []byte{0xff, 0xff}},
		conv.OutboxRow{ID: 42, ConvID: "g:poison", Payload: eventPayload(t, evt)},
	)
	d := &fakeDeliverer{}
	r := conv.NewRelay(conv.RelayConfig{
		Store: ob, Deliver: d, Interval: 1,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	if n := r.DrainOnce(context.Background()); n != 2 {
		t.Fatalf("drained %d, want 2", n)
	}
	if _, ok := ob.failed[41]; !ok {
		t.Fatal("poison row was not recorded as failure")
	}
	if _, ok := ob.sent[42]; !ok {
		t.Fatal("record after poison row was not delivered")
	}
	if len(d.calls) != 1 || d.calls[0].Cmid != conv.EventCmid(42) {
		t.Fatalf("delivered %v, want only evt-42", d.calls)
	}
}

// outbox 行已经记下 seq(上一次投递成功、但标记失败)→ 只补标记,不再 produce。
//
// 这是 L4 的第一层防御:避免重复 produce 把同一条事件送进 raw;
// 第二层是 sequencer 的持久去重(跨窗口的重投拿回原 seq)。
func TestRelaySkipsProduceWhenSeqKnown(t *testing.T) {
	evt := &convv1.ConvEvent{
		Type:   convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED,
		ConvId: "g:known", ActorUid: 1, TargetUid: 2,
	}
	ob := newFakeOutbox(conv.OutboxRow{
		ID: 51, ConvID: "g:known", Payload: eventPayload(t, evt), Seq: 7,
	})
	d := &fakeDeliverer{}
	r := conv.NewRelay(conv.RelayConfig{
		Store: ob, Deliver: d, Interval: 1,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("drained %d, want 1", n)
	}
	if len(d.calls) != 0 {
		t.Fatalf("delivered %d times, want 0 (seq already known)", len(d.calls))
	}
	if _, ok := ob.sent[51]; !ok {
		t.Fatal("row with known seq was not marked sent")
	}
	if got := ob.sentSeq[51]; got != 7 {
		t.Fatalf("recorded seq = %d, want 7", got)
	}
}

// 首次投递成功时必须把 seq 记到 outbox 行上。
func TestRelayPersistsAssignedSeq(t *testing.T) {
	evt := &convv1.ConvEvent{
		Type:   convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_LEFT,
		ConvId: "g:persist", ActorUid: 3, TargetUid: 3,
	}
	ob := newFakeOutbox(conv.OutboxRow{ID: 52, ConvID: "g:persist", Payload: eventPayload(t, evt)})
	d := &fakeDeliverer{} // 返回 Seq = 调用序号
	r := conv.NewRelay(conv.RelayConfig{
		Store: ob, Deliver: d, Interval: 1,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	r.DrainOnce(context.Background())
	got, ok := ob.sentSeq[52]
	if !ok || got != 1 {
		t.Fatalf("persisted seq = %d (ok=%v), want 1", got, ok)
	}
}
