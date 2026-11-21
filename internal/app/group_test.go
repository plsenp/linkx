package app

import (
	"context"
	"errors"
	"testing"
	"time"
)

// WaitFirst 返回第一个退出的子系统,并且把 pending 记账减一;
// WaitRest 只等剩下的,不会重复等已消费的那个。
func TestGroupWaitFirstThenRest(t *testing.T) {
	g := NewGroup(3)
	release := make(chan struct{})

	g.Go("first", func() error {
		<-release
		return nil
	})
	g.Go("second", func() error {
		<-release
		return errors.New("boom")
	})

	close(release)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var firstErr error
	r, ok := g.WaitFirst(ctx, nil)
	if !ok {
		t.Fatal("WaitFirst returned ok=false, want a result")
	}
	if r.Name == "" {
		t.Fatal("result has no name")
	}
	firstErr = r.Err
	if got := g.Pending(); got != 1 {
		t.Fatalf("pending after WaitFirst = %d, want 1", got)
	}
	restErr := g.WaitRest(ctx)
	if got := g.Pending(); got != 0 {
		t.Fatalf("pending after WaitRest = %d, want 0", got)
	}
	// 两个子系统同时退出,谁先被 WaitFirst 取走不确定;错误必须从
	// 两次等待中的某一次冒出来,不能丢。
	err := firstErr
	if err == nil {
		err = restErr
	}
	if err == nil || err.Error() != "boom" {
		t.Fatalf("subsystem error lost: first=%v rest=%v", firstErr, restErr)
	}
}

// 正常关停(context.Canceled)不能当成故障返回。
func TestGroupIgnoresShutdownErrors(t *testing.T) {
	g := NewGroup(2)
	g.Go("a", func() error { return context.Canceled })
	g.Go("b", func() error { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, ok := g.WaitFirst(ctx, nil); !ok {
		t.Fatal("WaitFirst returned ok=false")
	}
	if err := g.WaitRest(ctx); err != nil {
		t.Fatalf("WaitRest = %v, want nil for shutdown errors", err)
	}
}

// ctx 取消且没有子系统退出时,WaitFirst 返回 ok=false(信号路径)。
func TestGroupWaitFirstCtx(t *testing.T) {
	g := NewGroup(1)
	block := make(chan struct{})
	defer close(block)
	g.Go("blocked", func() error { <-block; return nil })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, ok := g.WaitFirst(ctx, nil); ok {
		t.Fatal("WaitFirst with canceled ctx returned a result")
	}
}

// fatal 通道优先于子系统,名字固定为 FatalName,便于 cmd 区分日志。
func TestGroupFatalChannel(t *testing.T) {
	g := NewGroup(1)
	block := make(chan struct{})
	defer close(block)
	g.Go("blocked", func() error { <-block; return nil })

	fatal := make(chan error, 1)
	fatal <- errors.New("partition abandoned")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	r, ok := g.WaitFirst(ctx, fatal)
	if !ok || r.Name != FatalName {
		t.Fatalf("WaitFirst = (%+v, %v), want fatal", r, ok)
	}
	if r.Err == nil || r.Err.Error() != "partition abandoned" {
		t.Fatalf("fatal err = %v", r.Err)
	}
	if got := g.Pending(); got != 1 {
		t.Fatalf("pending = %d, want 1 (fatal is not a subsystem)", got)
	}
}

// WaitRest 在 ctx 超时时返回,不无限等卡住的子系统。
func TestGroupWaitRestTimesOut(t *testing.T) {
	g := NewGroup(1)
	block := make(chan struct{})
	defer close(block)
	g.Go("stuck", func() error { <-block; return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- g.WaitRest(ctx) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("WaitRest did not return on ctx timeout")
	}
}
