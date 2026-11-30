package sequencer

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"testing"
	"time"
)

// newBackpressureWorker 构造一个上限极小、快照间隔极短的 Worker,
// 用于验证背压:快照持续失败时待持久化状态只增不减。
func newBackpressureWorker(st *fakeStore, maxPending int, interval time.Duration) (*Worker, *fakeSink, *fakeReplier) {
	claim, _ := st.Claim(context.Background(), 0)
	sink, rep := &fakeSink{}, newFakeReplier()
	w := NewWorker(Config{
		Partition:         0,
		DeliveryTimeout:   100 * time.Millisecond,
		DedupWindow:       5 * time.Minute,
		SnapshotInterval:  interval,
		MaxPendingEntries: maxPending,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, claim, st, sink, rep)
	return w, sink, rep
}

// TestBackpressureWhenPendingHitsLimit 验证 SQ-02:快照持续失败时,待持久化
// 状态达到硬上限会暂停消费(背压),而不是无限增长到 OOM。
//
// 背压链路:消费停止 → dispatch 队列填满 → 分区被 pause → broker 积压。
// 内存有界是这里唯一能直接断言的部分。
func TestBackpressureWhenPendingHitsLimit(t *testing.T) {
	st := newFakeStore()
	st.failAfter = 1 // 第一次快照成功后 PG "故障":待持久化只增不减
	w, _, _ := newBackpressureWorker(st, 4, 2*time.Millisecond)
	cancel, errCh := start(w)
	defer func() { cancel(); <-errCh }()

	for i := 0; i < 20; i++ {
		w.In() <- []RawRecord{rec(int64(i), int64(1000+i), "A", "u1", fmt.Sprintf("m%d", i))}
	}

	waitFor(t, 3*time.Second, "backpressure", func() bool { return w.Stats().Backpressure > 0 })
	// 第一次快照会成功(清空 pending),之后持续失败;等失败真的发生再断言。
	waitFor(t, 3*time.Second, "snapshot failures", func() bool { return w.Stats().SnapshotFailures > 0 })
	if got := w.Stats().PendingEntries; got > 8 {
		t.Fatalf("pending entries = %d, want bounded (limit 4 + 单批余量)", got)
	}
}

// TestBackpressureReleasesAfterSnapshotRecovers 验证 PG 恢复后自动退出背压、
// 继续消费 —— 背压不能变成永久停摆。
func TestBackpressureReleasesAfterSnapshotRecovers(t *testing.T) {
	st := newFakeStore()
	st.failAfter = 1
	w, _, rep := newBackpressureWorker(st, 4, 2*time.Millisecond)
	cancel, errCh := start(w)
	defer func() { cancel(); <-errCh }()

	for i := 0; i < 20; i++ {
		w.In() <- []RawRecord{rec(int64(i), int64(1000+i), "A", "u1", fmt.Sprintf("m%d", i))}
	}
	waitFor(t, 3*time.Second, "backpressure", func() bool { return w.Stats().Backpressure > 0 })

	// PG 恢复。
	st.mu.Lock()
	st.failAfter = -1
	st.mu.Unlock()

	// 恢复后积压的批次必须继续被处理(seq 回复数增长),而不是永久卡在背压里。
	before := rep.count()
	waitFor(t, 3*time.Second, "consumption resumes", func() bool { return rep.count() > before })
}

// TestQueueBytesTracksConsumption 守 SQ-03 的字节计数:dispatch 侧累加,
// worker 消费后扣减。字节限流依赖它,计数漏减会让分区被永久暂停。
func TestQueueBytesTracksConsumption(t *testing.T) {
	st, sink, rep := newFakeStore(), &fakeSink{}, newFakeReplier()
	w := newTestWorker(st, sink, rep, 5*time.Minute)
	cancel, errCh := start(w)
	defer func() { cancel(); <-errCh }()

	batch := []RawRecord{
		rec(0, 1000, "A", "u1", "m1"),
		rec(1, 1001, "A", "u1", "m2"),
	}
	w.AddQueueBytes(BatchBytes(batch))
	if got := w.QueueBytes(); got != int64(len("x"))*2 {
		t.Fatalf("QueueBytes = %d, want 2(body 各 1 字节)", got)
	}
	w.In() <- batch
	waitFor(t, 2*time.Second, "batch consumed", func() bool { return rep.count() == 2 })
	waitFor(t, 2*time.Second, "queue bytes drained", func() bool { return w.QueueBytes() == 0 })
}
