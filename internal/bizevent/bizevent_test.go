package bizevent

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/internal/seqmsg"
	"github.com/plsenp/linkx/internal/sequencer"
)

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// rec 构造一条 kafka-seq 记录。header 约定与 sequencer 一致:
// seq 是 8 字节大端,sender 是十进制字符串。
func rec(conv string, seq int64, kind string) *kgo.Record {
	seqB := make([]byte, 8)
	binary.BigEndian.PutUint64(seqB, uint64(seq))
	hdrs := []kgo.RecordHeader{
		{Key: sequencer.HdrSeq, Value: seqB},
		{Key: sequencer.HdrSender, Value: []byte("1001")},
	}
	if kind != "" {
		hdrs = append(hdrs, kgo.RecordHeader{Key: sequencer.HdrKind, Value: []byte(kind)})
	}
	return &kgo.Record{
		Topic: "kafka-seq", Partition: 0, Offset: seq,
		Key: []byte(conv), Value: []byte("body"), Headers: hdrs,
	}
}

// broken 构造一条缺 seq 的记录 —— Parse 会拒。
func broken() *kgo.Record {
	return &kgo.Record{Key: []byte("g:1"), Value: []byte("x")}
}

func newTestConsumer(cfg Config) *Consumer {
	if cfg.Logger == nil {
		cfg.Logger = quiet()
	}
	return &Consumer{cfg: cfg, log: cfg.Logger}
}

// ---- GroupName ----

// 前缀不是美观问题:消费组是全局命名空间,和骨架撞名会让两边都只拿到
// 一部分数据,而且谁都不报错。
func TestGroupNameHasPrefix(t *testing.T) {
	if got := GroupName("stat"); got != "linkx-biz-stat" {
		t.Fatalf("GroupName(stat) = %q", got)
	}
	if got := GroupName("  Stats  "); got != "linkx-biz-stats" {
		t.Fatalf("GroupName 应当 trim 并转小写,得到 %q", got)
	}
	// 不同业务必须不同组,否则它们抢分区。
	if GroupName("a") == GroupName("b") {
		t.Fatal("两个业务用了同一个消费组")
	}
}

// ---- Policy ----

func TestGiveUpPerPolicy(t *testing.T) {
	cases := []struct {
		policy   Policy
		max      int
		attempts int
		want     bool
	}{
		// Skip:首次失败就放弃。
		{PolicySkip, 5, 0, true},
		{PolicySkip, 5, 3, true},
		// Retry:永不放弃。
		{PolicyRetry, 5, 0, false},
		{PolicyRetry, 5, 100, false},
		// RetryThenSkip:重试 MaxRetries 次之后放弃。
		{PolicyRetryThenSkip, 3, 0, false},
		{PolicyRetryThenSkip, 3, 2, false},
		{PolicyRetryThenSkip, 3, 3, true},
	}
	for _, tc := range cases {
		c := newTestConsumer(Config{Policy: tc.policy, MaxRetries: tc.max})
		if got := c.giveUp(tc.attempts); got != tc.want {
			t.Fatalf("policy=%v attempts=%d: giveUp=%v, want %v",
				tc.policy, tc.attempts, got, tc.want)
		}
	}
}

func TestPolicyRejectsUnknown(t *testing.T) {
	_, err := NewConsumer(Config{
		Brokers: []string{"127.0.0.1:1"}, Service: "x", Policy: 99,
		Handle: func(context.Context, []seqmsg.Message) error { return nil },
	})
	if err == nil {
		t.Fatal("未知策略应当启动失败,而不是跑起来之后按兜底分支静默运行")
	}
}

// ---- process ----

func TestProcessPassesAllValidMessages(t *testing.T) {
	var got []seqmsg.Message
	c := newTestConsumer(Config{
		Policy: PolicySkip,
		Handle: func(_ context.Context, b []seqmsg.Message) error {
			got = b
			return nil
		},
	})
	recs := []*kgo.Record{rec("g:1", 1, ""), rec("g:1", 2, ""), rec("g:2", 1, "")}
	if err := c.process(context.Background(), recs); err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("handler 收到 %d 条, want 3", len(got))
	}
	if s := c.Stats(); s.Processed != 3 || s.Batches != 1 || s.Invalid != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// 畸形记录被跳过但不阻塞 —— 它们不会因为重试而变好,而留着不提交会让
// 分区永久卡在那一条上。
func TestProcessSkipsMalformed(t *testing.T) {
	var got []seqmsg.Message
	c := newTestConsumer(Config{
		Policy: PolicyRetry,
		Handle: func(_ context.Context, b []seqmsg.Message) error {
			got = b
			return nil
		},
	})
	recs := []*kgo.Record{rec("g:1", 1, ""), broken(), rec("g:1", 2, "")}
	if err := c.process(context.Background(), recs); err != nil {
		t.Fatalf("process: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("handler 收到 %d 条, want 2(畸形那条被跳过)", len(got))
	}
	if s := c.Stats(); s.Invalid != 1 {
		t.Fatalf("Invalid = %d, want 1", s.Invalid)
	}
}

// 整批全是畸形:handler 不该被调用,否则业务方会看到一个空批并困惑
// 「为什么调我」。
func TestProcessAllMalformedSkipsHandler(t *testing.T) {
	called := false
	c := newTestConsumer(Config{
		Policy: PolicySkip,
		Handle: func(context.Context, []seqmsg.Message) error {
			called = true
			return nil
		},
	})
	if err := c.process(context.Background(), []*kgo.Record{broken(), broken()}); err != nil {
		t.Fatalf("process: %v", err)
	}
	if called {
		t.Fatal("全畸形的一批不该调用 handler")
	}
	if s := c.Stats(); s.Invalid != 2 || s.Batches != 0 {
		t.Fatalf("stats = %+v", s)
	}
}

// handler 的错误必须上抛 —— Run 靠它决定重试还是放弃。
// 吞掉错误等于「提交了 offset 但没处理」,那是静默丢数据。
func TestProcessPropagatesHandlerError(t *testing.T) {
	boom := errors.New("db down")
	c := newTestConsumer(Config{
		Policy: PolicyRetry,
		Handle: func(context.Context, []seqmsg.Message) error { return boom },
	})
	err := c.process(context.Background(), []*kgo.Record{rec("g:1", 1, "")})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	// 失败的那批没有算进 Processed。
	if s := c.Stats(); s.Processed != 0 {
		t.Fatalf("Processed = %d, 失败的批不该计入", s.Processed)
	}
}

// ---- 其他 ----

func TestNextBackoff(t *testing.T) {
	if got := nextBackoff(0); got != 100*time.Millisecond {
		t.Fatalf("首个退避 = %v", got)
	}
	if got := nextBackoff(20 * time.Second); got != 30*time.Second {
		t.Fatalf("封顶 = %v, want 30s", got)
	}
}

// 缺 Service 时必须启动失败:它决定消费组名,而空组名会让所有业务方
// 挤进同一个组、互相抢分区。
func TestRequiresService(t *testing.T) {
	_, err := NewConsumer(Config{
		Brokers: []string{"127.0.0.1:1"},
		Handle:  func(context.Context, []seqmsg.Message) error { return nil },
	})
	if err == nil {
		t.Fatal("缺 Service 应当报错")
	}
}
