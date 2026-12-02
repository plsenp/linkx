package sequencer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// ---------- fakes ----------

type fakeSeg struct {
	maxTs int64
	data  []byte
}

type fakeStore struct {
	mu        sync.Mutex
	epoch     int64
	ckptOff   int64
	ckptTs    int64
	convs     map[string]int64
	segs      []fakeSeg
	evts      map[EventKey]int64
	snaps     int
	failAfter int   // >=0:成功 failAfter 次后所有快照都返回错误(模拟 PG 故障)
	snapErr   error // 非 nil 时快照直接返回它(模拟围栏/冲突)

	// convSeqFails >0 时,接下来这么多次 LoadConvSeq 返回错误(模拟瞬时抖动)。
	convSeqFails atomic.Int64
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		convs:     map[string]int64{},
		evts:      map[EventKey]int64{},
		failAfter: -1,
	}
}

func (f *fakeStore) Claim(_ context.Context, _ int32) (Claim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.epoch++
	return Claim{Epoch: f.epoch, RawOffset: f.ckptOff, RawTs: f.ckptTs}, nil
}

func (f *fakeStore) LoadConvSeq(_ context.Context, ids []string) (map[string]int64, error) {
	if f.convSeqFails.Add(-1) >= 0 {
		return nil, errors.New("pg: connection reset by peer")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]int64{}
	for _, id := range ids {
		if v, ok := f.convs[id]; ok {
			out[id] = v
		}
	}
	return out, nil
}

func (f *fakeStore) LoadDedupSegs(_ context.Context, _ int32, since int64) ([][]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out [][]byte
	for _, s := range f.segs {
		if s.maxTs >= since {
			out = append(out, s.data)
		}
	}
	return out, nil
}

func (f *fakeStore) LoadEventDedup(_ context.Context, keys []EventKey) (map[EventKey]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[EventKey]int64, len(keys))
	for _, k := range keys {
		if v, ok := f.evts[k]; ok {
			out[k] = v
		}
	}
	return out, nil
}

func (f *fakeStore) evtCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.evts)
}

func (f *fakeStore) Snapshot(_ context.Context, s Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s.Epoch != f.epoch {
		return ErrFenced
	}
	if f.snapErr != nil {
		return f.snapErr
	}
	if f.failAfter >= 0 && f.snaps >= f.failAfter {
		return errors.New("pg unavailable")
	}
	f.ckptOff, f.ckptTs = s.RawOffset, s.RawTs
	for _, c := range s.Convs {
		f.convs[c.ID] = c.Last
	}
	if len(s.DedupSeg) > 0 {
		f.segs = append(f.segs, fakeSeg{maxTs: s.DedupMaxTs, data: s.DedupSeg})
	}
	for _, e := range s.EventDedup {
		if _, ok := f.evts[e.Key]; !ok { // 与 SQL 的 ON CONFLICT DO NOTHING 对齐
			f.evts[e.Key] = e.Seq
		}
	}
	kept := f.segs[:0]
	for _, sg := range f.segs {
		if sg.maxTs >= s.PruneBefore {
			kept = append(kept, sg)
		}
	}
	f.segs = kept
	f.snaps++
	return nil
}

func (f *fakeStore) ckpt() int64    { f.mu.Lock(); defer f.mu.Unlock(); return f.ckptOff }
func (f *fakeStore) snapCount() int { f.mu.Lock(); defer f.mu.Unlock(); return f.snaps }
func (f *fakeStore) convLast(id string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.convs[id]
}

// setSnapErr 让快照直接返回指定错误(模拟 conv_seq 被另一个分区写过)。
func (f *fakeStore) setSnapErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snapErr = err
}

// setFailAfter:>=0 时,成功这么多次快照后所有快照都失败;-1 恢复正常。
func (f *fakeStore) setFailAfter(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAfter = n
}

type fakeSink struct {
	mu   sync.Mutex
	out  []OutRecord
	fail bool
}

func (s *fakeSink) Emit(o OutRecord, done func(error)) {
	s.mu.Lock()
	s.out = append(s.out, o)
	fail := s.fail
	s.mu.Unlock()
	go func() { // 异步 ack,模拟 produce 回调
		if fail {
			done(errors.New("broker unavailable"))
			return
		}
		done(nil)
	}()
}

func (s *fakeSink) all() []OutRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]OutRecord(nil), s.out...)
}

// syncSink 在 Emit 内部同步回调 done,用来构造「第一条就失败」的确定性时序。
// fakeSink 是异步的,压不出「failErr 已置位后同批是否继续 emit」这个分支。
type syncSink struct {
	mu  sync.Mutex
	out []OutRecord
}

func (s *syncSink) Emit(o OutRecord, done func(error)) {
	s.mu.Lock()
	s.out = append(s.out, o)
	s.mu.Unlock()
	done(errors.New("broker unavailable"))
}

func (s *syncSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.out)
}

// manualSink 把 ack 交给测试控制,用来验证「原消息未 ack 时重试挂起」。
type manualSink struct {
	mu    sync.Mutex
	out   []OutRecord
	dones []func(error)
}

func (s *manualSink) Emit(o OutRecord, done func(error)) {
	s.mu.Lock()
	s.out = append(s.out, o)
	s.dones = append(s.dones, done)
	s.mu.Unlock()
}

func (s *manualSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.out)
}

func (s *manualSink) ack(i int, err error) {
	s.mu.Lock()
	d := s.dones[i]
	s.mu.Unlock()
	d(err)
}

// blockingSink 让首条 Emit 阻塞,用来验证 ctx 取消后积压的批次不会再被消费。
type blockingSink struct {
	release chan struct{}
	mu      sync.Mutex
	n       int
}

func (s *blockingSink) Emit(_ OutRecord, done func(error)) {
	s.mu.Lock()
	s.n++
	first := s.n == 1
	s.mu.Unlock()
	if first {
		<-s.release
	}
	done(nil)
}

func (s *blockingSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}

type fakeReplier struct {
	mu sync.Mutex
	m  map[string]Reply
}

func newFakeReplier() *fakeReplier { return &fakeReplier{m: map[string]Reply{}} }

func (r *fakeReplier) Reply(subject string, rep Reply) {
	if subject == "" {
		return
	}
	r.mu.Lock()
	r.m[subject] = rep
	r.mu.Unlock()
}

func (r *fakeReplier) get(subject string) (Reply, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.m[subject]
	return v, ok
}

func (r *fakeReplier) count() int { r.mu.Lock(); defer r.mu.Unlock(); return len(r.m) }

// ---------- helpers ----------

func newTestWorker(st *fakeStore, sink Sink, rep Replier, window time.Duration) *Worker {
	return newTestWorkerCfg(st, sink, rep, window, 5*time.Millisecond)
}

// newTestWorkerCfg 允许指定快照间隔:需要精确控制 ack 时序的用例(如 pending
// 挂起回复)必须关掉周期快照,否则 trySnapshot 里的 drain 会卡住 Run goroutine。
func newTestWorkerCfg(st *fakeStore, sink Sink, rep Replier, window, interval time.Duration) *Worker {
	claim, _ := st.Claim(context.Background(), 0)
	return NewWorker(Config{
		Partition: 0,
		// 显式给一个小的交付预算,否则 setDefaults 会把短窗口抬到 2xDeliveryTimeout,
		// 测窗口语义的用例(如 1s 窗口)就测不到边界了。
		DeliveryTimeout:  100 * time.Millisecond,
		DedupWindow:      window,
		SnapshotInterval: interval,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, claim, st, sink, rep)
}

func start(w *Worker) (cancel func(), errCh <-chan error) {
	ctx, c := context.WithCancel(context.Background())
	ch := make(chan error, 1)
	go func() { ch <- w.Run(ctx) }()
	return c, ch
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func rec(off, ts int64, conv, sender, cmid string) RawRecord {
	return RawRecord{Offset: off, TsMillis: ts, Conv: conv, Sender: sender, ClientMsgID: cmid,
		Reply: fmt.Sprintf("r%d", off), Body: []byte("x")}
}

// ---------- tests ----------

func TestSeqIsContiguousPerConvAndDuplicatesReuseSeq(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	cancel, errCh := start(w)

	w.In() <- []RawRecord{
		rec(0, 1000, "A", "u1", "m1"),
		rec(1, 1001, "B", "u1", "m1"),
		rec(2, 1002, "A", "u2", "m2"),
		rec(3, 1003, "A", "u1", "m1"), // 重试:应返回原 seq 且不再入 kafka-seq
		rec(4, 1004, "B", "u1", "m2"),
	}
	waitFor(t, 2*time.Second, "replies", func() bool { return rep.count() == 5 })

	got := map[string][]int64{}
	for _, o := range sink.all() {
		got[o.Conv] = append(got[o.Conv], o.Seq)
	}
	if fmt.Sprint(got["A"]) != "[1 2]" || fmt.Sprint(got["B"]) != "[1 2]" {
		t.Fatalf("unexpected seqs: %v", got)
	}
	if n := len(sink.all()); n != 4 {
		t.Fatalf("duplicate must not be emitted again, emitted %d", n)
	}
	r3, _ := rep.get("r3")
	if r3.Seq != 1 || !r3.Duplicate {
		t.Fatalf("duplicate reply = %+v", r3)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("graceful shutdown returned %v", err)
	}
	if st.ckpt() != 5 || st.convs["A"] != 2 || st.convs["B"] != 2 {
		t.Fatalf("final snapshot not committed: ckpt=%d convs=%v", st.ckpt(), st.convs)
	}
}

func genStream(n int) []RawRecord {
	convs := []string{"c1", "c2", "c3", "c4", "c5"}
	out := make([]RawRecord, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("m%d", i)
		if i >= 15 && i%7 == 6 {
			id = fmt.Sprintf("m%d", i-15) // 15%5==0:与原消息同一会话,模拟客户端重试
		}
		out = append(out, rec(int64(i), 1000+int64(i)*10, convs[i%len(convs)], "u1", id))
	}
	return out
}

// 核心性质:崩溃后从旧检查点重放,产出的 (conv, seq) 与首次处理逐条一致,
// 并且两次产出合并后每个会话的 seq 连续、无空洞、无重复。
func TestReplayAfterCrashIsDeterministic(t *testing.T) {
	const total, firstPhase = 200, 120
	stream := genStream(total)
	st := newFakeStore()
	st.failAfter = 2 // 前两次快照成功,之后 PG "故障":检查点停在中途

	sink1, rep1 := &fakeSink{}, newFakeReplier()
	w1 := newTestWorker(st, sink1, rep1, 5*time.Minute)
	cancel1, err1 := start(w1)
	for i := 0; i < firstPhase; i += 10 {
		w1.In() <- stream[i : i+10]
		time.Sleep(3 * time.Millisecond)
	}
	waitFor(t, 3*time.Second, "phase-1 replies", func() bool { return rep1.count() == firstPhase })
	waitFor(t, 3*time.Second, "first snapshot", func() bool { return st.ckpt() > 0 })

	// 崩溃:不做最终快照
	w1.SkipFinalSnapshot()
	cancel1()
	<-err1

	x := st.ckpt()
	t.Logf("replaying from raw offset %d (processed %d before crash)", x, firstPhase)
	st.mu.Lock()
	st.failAfter = -1
	st.mu.Unlock()

	sink2, rep2 := &fakeSink{}, newFakeReplier()
	w2 := newTestWorker(st, sink2, rep2, 5*time.Minute) // 新 epoch,从检查点起
	cancel2, err2 := start(w2)
	w2.In() <- stream[x:]
	waitFor(t, 3*time.Second, "phase-2 replies", func() bool { return rep2.count() == total-int(x) })
	cancel2()
	<-err2

	byOff1, byOff2 := map[int64]OutRecord{}, map[int64]OutRecord{}
	for _, o := range sink1.all() {
		byOff1[o.RawOffset] = o
	}
	for _, o := range sink2.all() {
		byOff2[o.RawOffset] = o
	}
	for off, o2 := range byOff2 {
		if o1, ok := byOff1[off]; ok && (o1.Conv != o2.Conv || o1.Seq != o2.Seq || o1.TsMillis != o2.TsMillis) {
			t.Fatalf("replay diverged at raw offset %d: %+v vs %+v", off, o1, o2)
		}
	}

	union := map[int64]OutRecord{}
	for k, v := range byOff1 {
		union[k] = v
	}
	for k, v := range byOff2 {
		union[k] = v
	}
	perConv := map[string][]int64{}
	seqOf := map[string]int64{} // conv|cmid -> seq
	for _, o := range union {
		perConv[o.Conv] = append(perConv[o.Conv], o.Seq)
		seqOf[o.Conv+"|"+o.ClientMsgID] = o.Seq
	}
	for c, seqs := range perConv {
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		for i, s := range seqs {
			if s != int64(i+1) {
				t.Fatalf("conv %s: seq not contiguous: %v", c, seqs)
			}
		}
	}
	// 重试的回复必须与原消息的 seq 一致
	for _, r := range stream[x:] {
		if _, emitted := union[r.Offset]; emitted {
			continue
		}
		rp, ok := rep2.get(r.Reply)
		if !ok || !rp.Duplicate || rp.Seq != seqOf[r.Conv+"|"+r.ClientMsgID] {
			t.Fatalf("duplicate at offset %d: reply=%+v want seq=%d", r.Offset, rp, seqOf[r.Conv+"|"+r.ClientMsgID])
		}
	}
}

func TestZombieIsFenced(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	_, _ = st.Claim(context.Background(), 0) // 新 owner 接管,epoch 前进

	cancel, errCh := start(w)
	defer cancel()
	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1")}

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrFenced) {
			t.Fatalf("expected ErrFenced, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("zombie worker was not fenced")
	}
	if st.snapCount() != 0 {
		t.Fatal("fenced worker must not commit anything")
	}
}

func TestProduceFailureAbandonsWithoutSnapshot(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{fail: true}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	cancel, errCh := start(w)
	defer cancel()
	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1"), rec(1, 1001, "A", "u1", "m2")}

	select {
	case err := <-errCh:
		if err == nil || errors.Is(err, ErrFenced) {
			t.Fatalf("expected produce failure, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not abandon after produce failure")
	}
	if st.snapCount() != 0 || st.ckpt() != 0 {
		t.Fatal("must not snapshot after a produce failure")
	}
	if rep.count() != 0 {
		t.Fatal("must not reply with a seq that was never acked")
	}
}

// conv_seq 被另一个分区写过,说明「一个 conv 只落一个分区」已被破坏。
// 这不是可重试的 PG 抖动:必须放弃分区,让进程退出,而不是继续发号。
func TestConvSeqConflictIsFatal(t *testing.T) {
	st, rep := newFakeStore(), newFakeReplier()
	st.setSnapErr(fmt.Errorf("%w: conv \"A\" cannot be written to partition 0", ErrConvSeqConflict))
	w := newTestWorker(st, &fakeSink{}, rep, 5*time.Minute)
	cancel, errCh := start(w)
	defer cancel()

	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1")}

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrConvSeqConflict) {
			t.Fatalf("Run returned %v, want ErrConvSeqConflict", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not abandon on conv_seq conflict")
	}
}

// 非用户记录(kind != "")在内存去重窗口过期后重投,必须拿回原 seq。
//
// 这是 outbox 无界重试的正确性依赖:一条事件投递成功但没被标记 sent,
// 重投可能发生在数分钟之后,此时内存窗口早已过期;没有持久去重就会分配
// 第二个 seq,时间线里出现两条同样的事件。
func TestEventRetryOutsideWindowReusesDurableSeq(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	// 窗口 100ms,便于用时间戳把它推远。
	w := newTestWorker(st, sink, rep, 100*time.Millisecond)
	cancel, _ := start(w)
	defer cancel()

	evt := func(off, ts int64, reply string) RawRecord {
		return RawRecord{
			Offset: off, TsMillis: ts, Conv: "A", Sender: "u1", ClientMsgID: "evt-7",
			Kind: "conv_event", Reply: reply, Body: []byte("event"),
		}
	}

	// 1) 事件首次投递 → seq 1
	w.In() <- []RawRecord{evt(0, 1000, "r0")}
	waitFor(t, 2*time.Second, "first event reply", func() bool { return rep.count() == 1 })
	// 2) 等快照把持久去重写下去
	waitFor(t, 2*time.Second, "event dedup persisted", func() bool { return st.evtCount() == 1 })

	// 3) 用一条普通消息把时间包络推远,让窗口必然过期
	w.In() <- []RawRecord{rec(1, 5000, "A", "u2", "m1")}
	waitFor(t, 2*time.Second, "user message reply", func() bool { return rep.count() == 2 })

	// 4) 重投同一个事件(ts 已超出窗口)
	w.In() <- []RawRecord{evt(2, 5001, "r2")}
	waitFor(t, 2*time.Second, "replay reply", func() bool { return rep.count() == 3 })

	r, _ := rep.get("r2")
	if r.Seq != 1 || !r.Duplicate {
		t.Fatalf("durable dedup hit = %+v, want seq 1 dup", r)
	}
	// 不能再 emit 一条记录:持久去重命中必须在分配之前。
	if n := len(sink.all()); n != 2 {
		t.Fatalf("emitted %d records, want 2 (event + user message)", n)
	}
	// 只有非用户记录会被持久化。
	if n := st.evtCount(); n != 1 {
		t.Fatalf("persisted %d event dedup rows, want 1", n)
	}
}

func TestDedupWindowAndTimeEnvelope(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, time.Second)
	cancel, errCh := start(w)

	w.In() <- []RawRecord{
		rec(0, 5000, "A", "u1", "x"), // seq 1
		rec(1, 5500, "A", "u1", "x"), // 窗口内的重试 → 原 seq
		rec(2, 1000, "A", "u1", "y"), // 时间戳倒退:包络停在 5500(offset 1 的峰值),seq 2
		rec(3, 7000, "A", "u1", "x"), // 超出窗口 → 新消息,seq 3
	}
	waitFor(t, 2*time.Second, "replies", func() bool { return rep.count() == 4 })
	cancel()
	<-errCh

	if r, _ := rep.get("r1"); r.Seq != 1 || !r.Duplicate {
		t.Fatalf("in-window retry: %+v", r)
	}
	if r, _ := rep.get("r3"); r.Seq != 3 || r.Duplicate {
		t.Fatalf("out-of-window resend must be a new message: %+v", r)
	}
	for _, o := range sink.all() {
		// 包络是"所有已见记录 ts 的最大值",不是上一条的 ts:offset 1 的 5500
		// 已经把包络推上去了,所以 offset 2 的倒退记录应沿用 5500。
		if o.RawOffset == 2 && o.TsMillis != 5500 {
			t.Fatalf("time envelope regressed: got %d, want 5500", o.TsMillis)
		}
	}
}

func TestOffsetGapIsFatal(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, time.Minute)
	cancel, errCh := start(w)
	defer cancel()
	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1"), rec(2, 1001, "A", "u1", "m2")}
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected gap error")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("gap not detected")
	}
}

func TestInvalidRecordIsSkippedWithoutConsumingSeq(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, time.Minute)
	cancel, errCh := start(w)
	w.In() <- []RawRecord{
		rec(0, 1000, "A", "u1", "m1"),
		rec(1, 1001, "A", "", "m2"), // 缺 sender
		rec(2, 1002, "A", "u1", "m3"),
	}
	waitFor(t, 2*time.Second, "replies", func() bool { return rep.count() == 3 })
	cancel()
	<-errCh
	if r, _ := rep.get("r1"); r.Status != StatusInvalid {
		t.Fatalf("expected invalid status, got %+v", r)
	}
	if r, _ := rep.get("r2"); r.Seq != 2 {
		t.Fatalf("invalid record must not leave a hole, got seq %d", r.Seq)
	}
}

func TestDedupSegmentCodecRoundTrip(t *testing.T) {
	var buf []byte
	k1, buf := makeKey(buf, "c", "u", "m1")
	k2, _ := makeKey(buf[:0], "c", "u", "m2")
	if k1 == k2 {
		t.Fatal("distinct inputs produced the same key")
	}
	in := []dedupEntry{{k1, 7, 100}, {k2, 8, 200}}
	out, err := decodeEntries(encodeEntries(in))
	if err != nil || len(out) != 2 || out[0] != in[0] || out[1] != in[1] {
		t.Fatalf("round trip failed: %v %v", out, err)
	}
	if _, err := decodeEntries(make([]byte, 31)); err == nil {
		t.Fatal("expected error for truncated segment")
	}
}

// produce 首条就失败时,同批剩余记录不能继续 emit:它们会被写进 kafka-seq,
// 而 Worker 随即退出、检查点回退,重放时再写一遍。
func TestProduceFailureStopsRemainingBatch(t *testing.T) {
	st, sink, rep := newFakeStore(), &syncSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	cancel, errCh := start(w)
	defer cancel()

	w.In() <- []RawRecord{
		rec(0, 1000, "A", "u1", "m1"),
		rec(1, 1001, "A", "u1", "m2"),
		rec(2, 1002, "A", "u1", "m3"),
	}
	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("expected produce failure")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not abandon after produce failure")
	}
	if n := sink.count(); n != 1 {
		t.Fatalf("emitted %d records after first produce failure, want 1", n)
	}
}

// 原消息还没被 kafka-seq 确认时,同一 cmid 的重试必须挂起,不能先回 seq。
func TestPendingReplyWaitsForOriginalAck(t *testing.T) {
	st, rep := newFakeStore(), newFakeReplier()
	sink := &manualSink{}
	// 周期快照会调 drain,把 Run goroutine 卡在未 ack 的记录上,这里关掉。
	w := newTestWorkerCfg(st, sink, rep, 5*time.Minute, time.Hour)
	cancel, errCh := start(w)

	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1")}
	waitFor(t, 2*time.Second, "first emit", func() bool { return sink.count() == 1 })

	w.In() <- []RawRecord{rec(1, 1001, "A", "u1", "m1")} // 重试
	waitFor(t, 2*time.Second, "duplicate counted", func() bool { return w.Stats().Duplicates == 1 })

	if _, ok := rep.get("r0"); ok {
		t.Fatal("original replied before its produce was acked")
	}
	if _, ok := rep.get("r1"); ok {
		t.Fatal("retry replied before the original was acked")
	}

	sink.ack(0, nil)
	waitFor(t, 2*time.Second, "both replies", func() bool { return rep.count() == 2 })

	if r, _ := rep.get("r0"); r.Seq != 1 || r.Duplicate {
		t.Fatalf("original reply = %+v", r)
	}
	if r, _ := rep.get("r1"); r.Seq != 1 || !r.Duplicate {
		t.Fatalf("retry reply = %+v, want seq 1 duplicate", r)
	}

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("graceful shutdown returned %v", err)
	}
}

// 快照失败后状态必须放回待持久化队列,恢复后追上检查点,且 conv_seq 不丢。
func TestSnapshotFailureRetriesAndMerges(t *testing.T) {
	st, rep := newFakeStore(), newFakeReplier()
	st.setFailAfter(1) // 第一次成功,之后模拟 PG 故障
	w := newTestWorker(st, &fakeSink{}, rep, 5*time.Minute)
	cancel, errCh := start(w)

	const n = 10
	for i := 0; i < n; i++ {
		w.In() <- []RawRecord{rec(int64(i), int64(1000+i), "A", "u1", fmt.Sprintf("m%d", i))}
		time.Sleep(2 * time.Millisecond)
	}
	waitFor(t, 2*time.Second, "first snapshot", func() bool { return st.ckpt() > 0 })
	waitFor(t, 2*time.Second, "snapshot failures observed", func() bool { return w.Stats().SnapshotFailures > 0 })
	waitFor(t, 2*time.Second, "all replies", func() bool { return rep.count() == n })

	st.setFailAfter(-1)
	waitFor(t, 3*time.Second, "checkpoint catches up", func() bool { return st.ckpt() == n })

	if got := st.convLast("A"); got != n {
		t.Fatalf("conv A last_seq = %d, want %d", got, n)
	}
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("graceful shutdown returned %v", err)
	}
}

// 会话被淘汰后重新从 PG 载入,last_seq 不能回退:淘汰的前提是「干净且已持久化」。
func TestConvEvictionKeepsPersistedState(t *testing.T) {
	st, rep := newFakeStore(), newFakeReplier()
	claim, _ := st.Claim(context.Background(), 0)
	w := NewWorker(Config{
		Partition:        0,
		DedupWindow:      5 * time.Minute,
		SnapshotInterval: 5 * time.Millisecond,
		MaxConvs:         4,
		Logger:           slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, claim, st, &fakeSink{}, rep)
	cancel, errCh := start(w)

	const n = 20
	for i := 0; i < n; i++ {
		w.In() <- []RawRecord{rec(int64(i), int64(1000+i), fmt.Sprintf("c%d", i), "u1", "m1")}
		time.Sleep(8 * time.Millisecond) // 留出快照时间,让会话变干净从而可被淘汰
	}
	waitFor(t, 3*time.Second, "replies", func() bool { return rep.count() == n })
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("graceful shutdown returned %v", err)
	}

	if got := st.ckpt(); got != n {
		t.Fatalf("checkpoint = %d, want %d", got, n)
	}
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("c%d", i)
		if got := st.convLast(id); got != 1 {
			t.Fatalf("conv %s last_seq = %d after eviction, want 1", id, got)
		}
	}
}

// 重启后去重表从 PG 的段恢复:窗口内的重试仍然命中原 seq,且不重新 emit。
func TestDedupSurvivesRestart(t *testing.T) {
	st := newFakeStore()
	sink1, rep1 := &fakeSink{}, newFakeReplier()
	w1 := newTestWorker(st, sink1, rep1, 5*time.Minute)
	cancel1, err1 := start(w1)

	w1.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1")}
	waitFor(t, 2*time.Second, "w1 reply", func() bool { return rep1.count() == 1 })
	waitFor(t, 2*time.Second, "w1 snapshot", func() bool { return st.ckpt() == 1 })
	cancel1()
	if err := <-err1; err != nil {
		t.Fatalf("w1 shutdown returned %v", err)
	}

	// 新 epoch,从检查点 offset 1 继续。
	sink2, rep2 := &fakeSink{}, newFakeReplier()
	w2 := newTestWorker(st, sink2, rep2, 5*time.Minute)
	cancel2, err2 := start(w2)
	w2.In() <- []RawRecord{rec(1, 1500, "A", "u1", "m1")}
	waitFor(t, 2*time.Second, "w2 reply", func() bool { return rep2.count() == 1 })
	cancel2()
	if err := <-err2; err != nil {
		t.Fatalf("w2 shutdown returned %v", err)
	}

	if n := len(sink2.all()); n != 0 {
		t.Fatalf("retry after restart was emitted %d times, want 0", n)
	}
	r, _ := rep2.get("r1")
	if r.Seq != 1 || !r.Duplicate {
		t.Fatalf("retry after restart = %+v, want seq 1 duplicate", r)
	}
}

// DedupWindow 必须覆盖 produce 的交付预算:未 ack 的条目被窗口淘汰后,
// markAcked 找不到它,同一 cmid 的重试会拿到第二个 seq。配置过小时自动抬升。
func TestDedupWindowRaisedAboveDeliveryTimeout(t *testing.T) {
	st, rep := newFakeStore(), newFakeReplier()
	claim, _ := st.Claim(context.Background(), 0)
	w := NewWorker(Config{
		Partition:       0,
		DedupWindow:     time.Second, // 远小于交付预算
		DeliveryTimeout: 30 * time.Second,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, claim, st, &fakeSink{}, rep)

	if w.windowMs != 60_000 {
		t.Fatalf("windowMs = %d, want 60000 (2x delivery timeout)", w.windowMs)
	}
}

// ctx 取消后积压的批次不能再被消费:那些 offset 不在最终快照里,应由新 owner 重读。
func TestCancelDropsQueuedBatches(t *testing.T) {
	st, rep := newFakeStore(), newFakeReplier()
	sink := &blockingSink{release: make(chan struct{})}
	w := newTestWorkerCfg(st, sink, rep, 5*time.Minute, time.Hour)
	cancel, errCh := start(w)

	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m0")}
	waitFor(t, 2*time.Second, "worker blocked in emit", func() bool { return sink.count() == 1 })

	// 批次量要足够大:Run 的 select 在 ctx.Done 与 in 之间随机选,样本小的时候
	// 可能一次都没选中 in,测不出「取消后继续消费」这个缺陷。
	for i := 1; i <= 50; i++ {
		w.In() <- []RawRecord{rec(int64(i), int64(1000+i), "A", "u1", fmt.Sprintf("m%d", i))}
	}
	cancel()
	close(sink.release) // 放行首条 produce

	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("graceful shutdown returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not exit after cancel")
	}
	if n := sink.count(); n != 1 {
		t.Fatalf("consumed %d batches after cancel, want 1", n)
	}
}

// TestLoadConvSeqTransientFailureDoesNotKillWorker 验证 SQ-04:只读查询
// 瞬时失败(连接重置)应当有限重试后继续,而不是让整个分区重启。
//
// 原来是 fatal:一次抖动 → 64 分区重启 → 把 PG 再打一遍。
func TestLoadConvSeqTransientFailureDoesNotKillWorker(t *testing.T) {
	st := newFakeStore()
	st.convSeqFails.Store(1) // 第一次 LoadConvSeq 失败,第二次成功
	sink, rep := &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	cancel, errCh := start(w)

	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1")}

	// 重试后应当正常拿到 seq 回复,而不是 worker 退出。
	waitFor(t, 3*time.Second, "reply after transient failure", func() bool { return rep.count() == 1 })

	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("worker exited with %v, want nil(瞬时失败应被重试吸收)", err)
	}
}

// TestLoadConvSeqCancelledDuringRetryIsCleanShutdown 验证重试期间 ctx 取消
// 走正常关停语义,不把「revoke/关停」当成故障。
func TestLoadConvSeqCancelledDuringRetryIsCleanShutdown(t *testing.T) {
	st := newFakeStore()
	st.convSeqFails.Store(100) // 一直失败
	sink, rep := &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	cancel, errCh := start(w)

	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1")}
	time.Sleep(30 * time.Millisecond) // 让它进入重试退避
	cancel()

	if err := <-errCh; err != nil {
		t.Fatalf("worker exited with %v, want nil(关停不算故障)", err)
	}
}

// stageRecorder 记录观测到的阶段名与次数。
type stageRecorder struct {
	mu     sync.Mutex
	stages map[string]int
}

func (o *stageRecorder) Observe(stage string, _ time.Duration) {
	o.mu.Lock()
	if o.stages == nil {
		o.stages = make(map[string]int)
	}
	o.stages[stage]++
	o.mu.Unlock()
}

func (o *stageRecorder) has(stage string) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.stages[stage] > 0
}

// TestWorkerObservesReplyStages 验证 reply 延迟拆解的三个埋点都存在:
// raw_age(poll/队列排队)、emit_ack(produce 等待)、reply(NATS 发布)。
//
// 这三个值合起来解释「ingress 等 seq 的 8ms 花在哪」—— handleBatch 只有
// 0.1ms,其余全在这三段里。
func TestWorkerObservesReplyStages(t *testing.T) {
	st := newFakeStore()
	sink, rep := &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	obsRec := &stageRecorder{}
	w.observer = obsRec
	cancel, _ := start(w)

	w.In() <- []RawRecord{rec(0, 1000, "A", "u1", "m1")}
	waitFor(t, 3*time.Second, "reply", func() bool { return rep.count() == 1 })
	cancel()

	for _, stage := range []string{
		StageRawAge, StageEmitAck, StageReply,
		StagePrefetch, StageProcess, StageTotal,
	} {
		if !obsRec.has(stage) {
			t.Fatalf("缺少阶段观测 %q", stage)
		}
	}
}
