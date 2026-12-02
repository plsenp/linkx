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
	nextAt  map[int64]int64
	dead    map[int64]int64

	loadErr error
}

func newFakeOutbox(rows ...conv.OutboxRow) *fakeOutbox {
	return &fakeOutbox{
		rows:    rows,
		sent:    make(map[int64]int64),
		sentSeq: make(map[int64]int64),
		failed:  make(map[int64]string),
		nextAt:  make(map[int64]int64),
		dead:    make(map[int64]int64),
	}
}

func (f *fakeOutbox) LoadUnsentOutbox(_ context.Context, batch int32) ([]conv.OutboxRow, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.loadErr != nil {
		return nil, f.loadErr
	}
	now := time.Now().UnixMilli()
	var out []conv.OutboxRow
	for _, r := range f.rows {
		if _, ok := f.sent[r.ID]; ok {
			continue
		}
		if _, ok := f.dead[r.ID]; ok {
			continue
		}
		if at := f.nextAt[r.ID]; at > now {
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
		if _, ok := f.dead[r.ID]; ok {
			continue
		}
		if at := f.nextAt[r.ID]; at > time.Now().UnixMilli() {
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

func (f *fakeOutbox) MarkOutboxFailed(_ context.Context, id int64, reason string, nextAttemptMS int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sent[id]; ok {
		return false, nil
	}
	if _, ok := f.dead[id]; ok {
		return false, nil
	}
	f.failed[id] = reason
	f.nextAt[id] = nextAttemptMS
	for i := range f.rows {
		if f.rows[i].ID == id {
			f.rows[i].Attempts++
			break
		}
	}
	return true, nil
}

func (f *fakeOutbox) MarkOutboxDead(_ context.Context, id int64, reason string, deadMS int64) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.sent[id]; ok {
		return false, nil
	}
	if _, ok := f.dead[id]; ok {
		return false, nil
	}
	f.failed[id] = reason
	f.dead[id] = deadMS
	for i := range f.rows {
		if f.rows[i].ID == id {
			f.rows[i].Attempts++
			break
		}
	}
	return true, nil
}

func (f *fakeOutbox) PruneOutbox(context.Context, int64, int64) (int64, error) { return 0, nil }

func (f *fakeOutbox) PendingOutboxCount(context.Context) (int64, int64, error) { return 0, 0, nil }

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
		// 退避调到 1ms:测试要验证「退避到期后重试」,不能真等 1s。
		BaseBackoff: time.Millisecond,
		MaxBackoff:  time.Millisecond,
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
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

	// 退避到期后第二次成功。
	time.Sleep(3 * time.Millisecond)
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
	// 定时扫描接手(等退避到期)。
	time.Sleep(3 * time.Millisecond)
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

// 单条投递卡住(seq 回复丢失)时,relay 必须按 DeliverTimeout 放弃这一条、
// 记退避、继续处理后面的记录。原实现会停掉整轮:一条坏记录 = 全部会话停摆。
func TestRelayContinuesPastStuckDeliver(t *testing.T) {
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

	if n != 2 {
		t.Fatalf("drained %d, want 2 (stuck record must not block the rest)", n)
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
	// 两条都尝试过:第一条卡住不影响第二条。
	if d.count() != 2 {
		t.Fatalf("delivery attempted %d times, want 2", d.count())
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

// alwaysFailDeliverer 对所有投递都失败,用于死信/退避测试。
type alwaysFailDeliverer struct{ calls int }

func (f *alwaysFailDeliverer) Send(context.Context, deliver.Outbound) (deliver.Result, error) {
	f.calls++
	return deliver.Result{}, errors.New("permanent failure")
}

// TestRelayBackoffSchedulesRetry 验证失败后安排了退避时间(不是立即重试):
// next_attempt_ts 让扫描跳过这条记录,坏记录才不会挡住后面的会话。
func TestRelayBackoffSchedulesRetry(t *testing.T) {
	evt := &convv1.ConvEvent{Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, ConvId: "g:b", ActorUid: 1, TargetUid: 2}
	ob := newFakeOutbox(conv.OutboxRow{ID: 61, ConvID: "g:b", Payload: eventPayload(t, evt)})
	d := &alwaysFailDeliverer{}
	r := conv.NewRelay(conv.RelayConfig{
		Store: ob, Deliver: d, Interval: 1,
		BaseBackoff: 50 * time.Millisecond, MaxBackoff: time.Second,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	before := time.Now().UnixMilli()
	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("drained %d, want 1", n)
	}
	ob.mu.Lock()
	next := ob.nextAt[61]
	ob.mu.Unlock()
	if next < before+40 { // 50ms 退避,留 10ms 余量;单位是毫秒
		t.Fatalf("next_attempt_ts = %d, want at least %d (backoff not applied)", next, before+40)
	}
}

// TestRelayDeadLetterAfterMaxAttempts 验证超过重试上限后进死信、不再重试,
// 且死信有计数信号(Stats)与日志(Error)。
func TestRelayDeadLetterAfterMaxAttempts(t *testing.T) {
	evt := &convv1.ConvEvent{Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, ConvId: "g:dead", ActorUid: 1, TargetUid: 2}
	ob := newFakeOutbox(conv.OutboxRow{ID: 62, ConvID: "g:dead", Payload: eventPayload(t, evt)})
	d := &alwaysFailDeliverer{}
	r := conv.NewRelay(conv.RelayConfig{
		Store: ob, Deliver: d, Interval: 1,
		MaxAttempts: 2, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	// 第一次失败:attempts=1,进退避。
	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("first drain = %d, want 1", n)
	}
	ob.mu.Lock()
	_, deadAfterFirst := ob.dead[62]
	ob.mu.Unlock()
	if deadAfterFirst {
		t.Fatal("record must not be dead-lettered after the first failure")
	}

	// 第二次失败:attempts=2 >= MaxAttempts,进死信。
	time.Sleep(3 * time.Millisecond)
	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("second drain = %d, want 1", n)
	}
	ob.mu.Lock()
	_, dead := ob.dead[62]
	ob.mu.Unlock()
	if !dead {
		t.Fatal("record must be dead-lettered after reaching MaxAttempts")
	}
	if got := r.Stats().Dead; got != 1 {
		t.Fatalf("Stats().Dead = %d, want 1", got)
	}

	// 死信行不再被取出来,也不再尝试投递。
	time.Sleep(3 * time.Millisecond)
	if n := r.DrainOnce(context.Background()); n != 0 {
		t.Fatalf("drain after dead-letter = %d, want 0", n)
	}
	if d.calls != 2 {
		t.Fatalf("delivery attempted %d times, want 2", d.calls)
	}
}

// TestRelayPoisonRecordDoesNotBlockOthers 验证一条永久失败的记录不会挡住
// 其他会话:第一轮它失败并进退避,同一轮后面的记录照常投递。
func TestRelayPoisonRecordDoesNotBlockOthers(t *testing.T) {
	bad := &convv1.ConvEvent{Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, ConvId: "g:bad", ActorUid: 1, TargetUid: 2}
	good := &convv1.ConvEvent{Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, ConvId: "g:good", ActorUid: 1, TargetUid: 3}
	ob := newFakeOutbox(
		conv.OutboxRow{ID: 63, ConvID: "g:bad", Payload: eventPayload(t, bad)},
		conv.OutboxRow{ID: 64, ConvID: "g:good", Payload: eventPayload(t, good)},
	)
	d := &failByConvDeliverer{failConv: "g:bad"}
	r := newRelay(ob, d)

	if n := r.DrainOnce(context.Background()); n != 2 {
		t.Fatalf("drained %d, want 2 (poison record must not stop the batch)", n)
	}
	ob.mu.Lock()
	_, goodSent := ob.sent[64]
	_, badSent := ob.sent[63]
	ob.mu.Unlock()
	if !goodSent {
		t.Fatal("record after the poison one must be delivered")
	}
	if badSent {
		t.Fatal("poison record must not be marked sent")
	}
}

// failByConvDeliverer 对指定会话的投递失败,其余成功。
type failByConvDeliverer struct {
	failConv string
	mu       sync.Mutex
	calls    []deliver.Outbound
}

func (f *failByConvDeliverer) Send(_ context.Context, m deliver.Outbound) (deliver.Result, error) {
	f.mu.Lock()
	f.calls = append(f.calls, m)
	f.mu.Unlock()
	if m.Conv == f.failConv {
		return deliver.Result{}, errors.New("permanent failure for this conv")
	}
	return deliver.Result{Seq: 1}, nil
}

// invalidDeliverer 模拟 sequencer 判定畸形:返回 Invalid=true 且 Seq=0。
type invalidDeliverer struct{ calls int }

func (d *invalidDeliverer) Send(context.Context, deliver.Outbound) (deliver.Result, error) {
	d.calls++
	return deliver.Result{Invalid: true}, nil
}

// TestRelayInvalidResultNotMarkedSent 验证 CV-04:sequencer 明确判畸形时
// 绝不能以 seq=0 标记 sent —— 那是把事件静默丢弃。必须走失败路径(计
// attempts,到上限进死信),留下 Error 日志与指标。
func TestRelayInvalidResultNotMarkedSent(t *testing.T) {
	evt := &convv1.ConvEvent{Type: convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED, ConvId: "g:bad", ActorUid: 1, TargetUid: 2}
	ob := newFakeOutbox(conv.OutboxRow{ID: 71, ConvID: "g:bad", Payload: eventPayload(t, evt)})
	d := &invalidDeliverer{}
	r := conv.NewRelay(conv.RelayConfig{
		Store: ob, Deliver: d, Interval: 1,
		BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})

	if n := r.DrainOnce(context.Background()); n != 1 {
		t.Fatalf("drained %d, want 1", n)
	}

	ob.mu.Lock()
	_, sent := ob.sent[71]
	attempts := ob.rows[0].Attempts
	ob.mu.Unlock()
	if sent {
		t.Fatal("invalid event must not be marked sent (seq=0 等于静默丢弃)")
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1(必须走失败/退避路径)", attempts)
	}
	if got := r.Stats().Failed; got != 1 {
		t.Fatalf("Stats().Failed = %d, want 1", got)
	}
	if d.calls != 1 {
		t.Fatalf("deliver calls = %d, want 1", d.calls)
	}
}
