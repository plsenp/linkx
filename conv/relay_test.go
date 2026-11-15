package conv_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/conv"
	"github.com/plsenp/linkx/deliver"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// fakeOutbox 是内存版的 outbox。重试与幂等的验证不需要 PG。
type fakeOutbox struct {
	mu     sync.Mutex
	rows   []conv.OutboxRow
	sent   map[int64]int64
	failed map[int64]string

	loadErr error
}

func newFakeOutbox(rows ...conv.OutboxRow) *fakeOutbox {
	return &fakeOutbox{
		rows:   rows,
		sent:   make(map[int64]int64),
		failed: make(map[int64]string),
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

func (f *fakeOutbox) MarkOutboxSent(_ context.Context, id int64, sentMS int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sent[id]; ok {
		return false, nil
	}
	f.sent[id] = sentMS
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
