package store

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"sync/atomic"
	"testing"
	"time"
)

// 这些用例守的是一条实现约束:写入失败后的重试必须作用于内存里的同一批。
// franz-go 的 poll 位置在拉取时已推进,「不提交 + 重新 poll」不会重拉旧批,
// 而后续批次的提交会越过失败批的恢复点 —— 那条路是数据丢失。

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestInsertWithRetryRetriesSameBatch(t *testing.T) {
	msgs := []Message{{}, {}, {}}
	var calls atomic.Int64
	var seen [][]Message
	insert := func(ctx context.Context, got []Message) (int, error) {
		seen = append(seen, got)
		if calls.Add(1) < 3 {
			return 0, errors.New("pg is down")
		}
		return len(got), nil
	}

	n, err := insertWithRetry(context.Background(), insert, msgs, testLogger())
	if err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}
	if n != len(msgs) {
		t.Fatalf("expected %d written, got %d", len(msgs), n)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("expected 3 attempts (2 failures + 1 success), got %d", got)
	}
	for i, got := range seen {
		if !reflect.DeepEqual(got, msgs) {
			t.Fatalf("attempt %d received a different batch", i+1)
		}
	}
}

func TestInsertWithRetrySucceedsFirstTry(t *testing.T) {
	var calls atomic.Int64
	insert := func(ctx context.Context, got []Message) (int, error) {
		calls.Add(1)
		return len(got), nil
	}
	if _, err := insertWithRetry(context.Background(), insert, []Message{{}}, testLogger()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 attempt, got %d", got)
	}
}

func TestInsertWithRetryStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int64
	insert := func(ctx context.Context, got []Message) (int, error) {
		if calls.Add(1) == 2 {
			cancel() // 第二次失败后取消:重试循环必须停,不能把批硬写下去
		}
		return 0, errors.New("pg is down")
	}

	start := time.Now()
	_, err := insertWithRetry(ctx, insert, []Message{{}}, testLogger())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("expected 2 attempts before cancellation, got %d", got)
	}
	// 第二次的退避是 200ms;若 select 不响应取消,这里会等满整个退避。
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("cancellation took too long: %v", elapsed)
	}
}
