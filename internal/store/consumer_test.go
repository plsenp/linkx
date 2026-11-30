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

	"github.com/jackc/pgx/v5/pgconn"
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

	n, skipped, err := insertWithRetry(context.Background(), insert, msgs, testLogger())
	if err != nil {
		t.Fatalf("expected success after retries, got %v", err)
	}
	if n != len(msgs) || skipped != 0 {
		t.Fatalf("expected %d written / 0 skipped, got %d / %d", len(msgs), n, skipped)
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
	if _, _, err := insertWithRetry(context.Background(), insert, []Message{{}}, testLogger()); err != nil {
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
	_, _, err := insertWithRetry(ctx, insert, []Message{{}}, testLogger())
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

// TestInsertWithRetrySkipsPoisonRecord 验证 ST-01:整批里一条记录永久失败
// (约束违反/数据异常)时,逐条重试把它挑出来跳过,其余正常写入。
//
// 不跳过的话,这条毒消息会让整批无限重试、整个实例停摆 —— 其余分区的
// 数据全都不落库,比「少一条」严重得多。
func TestInsertWithRetrySkipsPoisonRecord(t *testing.T) {
	msgs := []Message{
		{Conv: "g:1", Seq: 1},
		{Conv: "g:poison", Seq: 1},
		{Conv: "g:2", Seq: 1},
	}
	insert := func(_ context.Context, got []Message) (int, error) {
		for _, m := range got {
			if m.Conv == "g:poison" {
				return 0, &pgconn.PgError{Code: "23505"} // unique_violation
			}
		}
		return len(got), nil
	}

	n, skipped, err := insertWithRetry(context.Background(), insert, msgs, testLogger())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 2 || skipped != 1 {
		t.Fatalf("stored=%d skipped=%d, want 2/1", n, skipped)
	}
}

// TestSchemaDriftIsRetriedNotSkipped 验证 42xxx(schema 漂移)不被当成永久
// 错误:它通常是部署事故(迁移没跑),跳过会让整批数据静默丢失;正确做法
// 是停摆 + 告警,等人工修复后重放。
func TestSchemaDriftIsRetriedNotSkipped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int64
	insert := func(_ context.Context, _ []Message) (int, error) {
		if calls.Add(1) == 2 {
			cancel()
		}
		return 0, &pgconn.PgError{Code: "42P01"} // undefined_table
	}

	_, skipped, err := insertWithRetry(ctx, insert, []Message{{Conv: "g:1", Seq: 1}}, testLogger())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if skipped != 0 {
		t.Fatalf("skipped = %d, schema drift must not be treated as poison", skipped)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2 (retried until cancel)", got)
	}
}
