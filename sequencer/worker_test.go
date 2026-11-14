package sequencer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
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
	snaps     int
	failAfter int // >=0:成功 failAfter 次后所有快照都返回错误(模拟 PG 故障)
}

func newFakeStore() *fakeStore {
	return &fakeStore{convs: map[string]int64{}, failAfter: -1}
}

func (f *fakeStore) Claim(_ context.Context, _ int32) (Claim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.epoch++
	return Claim{Epoch: f.epoch, RawOffset: f.ckptOff, RawTs: f.ckptTs}, nil
}

func (f *fakeStore) LoadConvSeq(_ context.Context, ids []string) (map[string]int64, error) {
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

func (f *fakeStore) Snapshot(_ context.Context, s Snapshot) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s.Epoch != f.epoch {
		return ErrFenced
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

func (f *fakeStore) ckpt() int64 { f.mu.Lock(); defer f.mu.Unlock(); return f.ckptOff }
func (f *fakeStore) snapCount() int { f.mu.Lock(); defer f.mu.Unlock(); return f.snaps }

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
	claim, _ := st.Claim(context.Background(), 0)
	return NewWorker(Config{
		Partition:        0,
		DedupWindow:      window,
		SnapshotInterval: 5 * time.Millisecond,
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

func TestDedupWindowAndTimeEnvelope(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, time.Second)
	cancel, errCh := start(w)

	w.In() <- []RawRecord{
		rec(0, 5000, "A", "u1", "x"), // seq 1
		rec(1, 5500, "A", "u1", "x"), // 窗口内的重试 → 原 seq
		rec(2, 1000, "A", "u1", "y"), // 时间戳倒退:包络保持 5000,seq 2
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
		if o.RawOffset == 2 && o.TsMillis != 5000 {
			t.Fatalf("time envelope regressed: %d", o.TsMillis)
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
