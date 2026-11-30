package kafkarun

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	seq "github.com/plsenp/linkx/internal/sequencer"
)

// checkPartitionCounts 是启动校验的纯函数部分。它守的是 seq 方案唯一的
// 运维不变量:同一个 conv 的所有记录必须由同一个分区处理。
func TestCheckPartitionCounts(t *testing.T) {
	tests := []struct {
		name     string
		raw, seq int
		expected int
		wantErr  string // 空 = 期望通过
	}{
		{name: "equal and matches expectation", raw: 64, seq: 64, expected: 64},
		{name: "equal without expectation", raw: 64, seq: 64, expected: 0},
		{name: "raw/seq mismatch", raw: 64, seq: 32, expected: 0, wantErr: "不一致"},
		{name: "topic differs from config", raw: 128, seq: 128, expected: 64, wantErr: "不一致"},
		{name: "empty metadata", raw: 0, seq: 0, expected: 64, wantErr: "empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkPartitionCounts(tt.raw, tt.seq, tt.expected)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("checkPartitionCounts(%d,%d,%d) = %v, want nil",
						tt.raw, tt.seq, tt.expected, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("checkPartitionCounts(%d,%d,%d) = nil, want error containing %q",
					tt.raw, tt.seq, tt.expected, tt.wantErr)
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %q, want it to contain %q", err, tt.wantErr)
			}
		})
	}
}

// 分区数漂移之所以必须拒绝启动,是因为它不会在运行时立刻报错,
// 只会让同一个 conv 落到两个分区、产生重复 seq。错误信息要把这个后果写出来,
// 否则运维只会看到「配置不一致」而不知道严重性。
func TestCheckPartitionCountsExplainsDuplicateSeq(t *testing.T) {
	err := checkPartitionCounts(128, 128, 64)
	if err == nil || !strings.Contains(err.Error(), "重复 seq") {
		t.Fatalf("error = %v, want it to mention 重复 seq", err)
	}
}

// ---- 关停竞态与预算 ----

type fakeStore struct {
	claimCalls atomic.Int64
}

func (f *fakeStore) Claim(context.Context, int32) (seq.Claim, error) {
	f.claimCalls.Add(1)
	return seq.Claim{Epoch: 1}, nil
}
func (f *fakeStore) LoadConvSeq(context.Context, []string) (map[string]int64, error) {
	return nil, nil
}
func (f *fakeStore) LoadDedupSegs(context.Context, int32, int64) ([][]byte, error) {
	return nil, nil
}
func (f *fakeStore) LoadEventDedup(context.Context, []seq.EventKey) (map[seq.EventKey]int64, error) {
	return nil, nil
}
func (f *fakeStore) Snapshot(context.Context, seq.Snapshot) error { return nil }

func testRunner(t *testing.T, st seq.Store) *Runner {
	t.Helper()
	r, err := NewRunner(Config{
		Brokers:    []string{"127.0.0.1:1"},
		Group:      "test-group",
		InstanceID: "test-1",
		RawTopic:   "raw", SeqTopic: "kafka-seq",
		Worker: seq.Config{Partition: 0},
	}, st, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewRunner: %v", err)
	}
	return r
}

// Close 的 ctx 是总预算:一个卡住的 worker(最终快照不走)不能让关停无限
// 等下去,超时后也要把 client 关掉、把 handle 表清空。
func TestCloseRespectsBudget(t *testing.T) {
	r := testRunner(t, &fakeStore{})
	h := &handle{cancel: func() {}, done: make(chan struct{})} // 永不关闭
	r.hs[7] = h

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	r.Close(ctx)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("Close 应在 ctx 到期后返回,实际等了 %v", d)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.hs) != 0 {
		t.Fatalf("Close 后 handle 表应清空: %v", r.hs)
	}
	if len(r.claims) != 0 {
		t.Fatalf("Close 后 claim 表应清空: %v", r.claims)
	}
}

// 关停中收到的分区分配必须忽略:不 Claim(不推进 epoch)、不启动 worker。
//
// 交错:Close 在取 handle 快照后,rebalance 回调把新分区分配给本实例;
// 旧实现会启动一个没人 stop 的 worker,随后 client 关闭让它的 emit 失败
// 并触发 fatal 假故障(还会因窗口内的最终快照与下一个 owner 的 Claim
// 交错而多推进一次 epoch)。
func TestOnAssignedIgnoredWhileClosing(t *testing.T) {
	st := &fakeStore{}
	r := testRunner(t, st)
	r.closing.Store(true)

	r.onAssigned(context.Background(), nil, map[string][]int32{"raw": {3, 4}})

	if got := st.claimCalls.Load(); got != 0 {
		t.Fatalf("关停中不应 Claim(epoch 不该前进),实际 %d 次", got)
	}
	r.mu.Lock()
	n := len(r.hs)
	r.mu.Unlock()
	if n != 0 {
		t.Fatalf("关停中不应登记新 worker,实际 %d 个", n)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	r.Close(ctx) // 清理 kgo client
}

// TestStopResumesPausedPartition 验证 SQ-01:被 dispatch 暂停的分区在
// revoke/lost(stop)时必须恢复拉取。
//
// 不恢复的话 kgo 的 paused 集合会跨 rebalance 残留(assign/revoke 都不清),
// 分区迁回后不再 fetch —— 无批次、无错误、无 fatal,只有 lag 上涨。
func TestStopResumesPausedPartition(t *testing.T) {
	cons, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1")) // 懒连接,不会真的拨号
	if err != nil {
		t.Fatalf("new kgo client: %v", err)
	}
	defer cons.Close()

	const topic = "raw"
	const p = int32(0)
	cons.PauseFetchPartitions(map[string][]int32{topic: {p}})

	done := make(chan struct{})
	close(done) // worker 已退出:stop 里的 <-h.done 立即返回
	h := &handle{w: nil, cancel: func() {}, done: done}

	r := &Runner{
		cfg:    Config{RawTopic: topic},
		log:    slog.New(slog.NewTextHandler(io.Discard, nil)),
		cons:   cons,
		claims: make(map[int32]*claimEntry),
		hs:     map[int32]*handle{p: h},
		paused: map[int32]*handle{p: h},
	}
	r.stop([]int32{p}, false) // lost=false:不碰 h.w(SkipFinalSnapshot)

	// PauseFetchPartitions(nil) 是「查询当前暂停集合」的约定用法。
	if paused := cons.PauseFetchPartitions(nil); len(paused[topic]) != 0 {
		t.Fatalf("paused partitions after stop = %v, want none (must resume)", paused[topic])
	}
	r.mu.Lock()
	_, stillHandled := r.hs[p]
	_, stillPaused := r.paused[p]
	r.mu.Unlock()
	if stillHandled || stillPaused {
		t.Fatalf("handle/paused state not cleaned: hs=%v paused=%v", stillHandled, stillPaused)
	}
}
