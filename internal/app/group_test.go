package app

import (
	"context"
	"errors"
	"io"
	"log/slog"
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

// WaitConsumerExit:消费者自己先退出时,第二次等待必须被跳过。
//
// 反向验证:传入 alreadyExited=false 走旧路径,这个测试会等满 timeout ——
// 它钉住的正是"正常退出也空等 15s 并打假告警"那个 bug。
func TestWaitConsumerExitSkipsWhenAlreadyExited(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ch := make(chan error, 1) // 故意留空:旧逻辑会在这里等超时
	start := time.Now()
	WaitConsumerExit(ch, true, 10*time.Second, log)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("alreadyExited 时应立即返回,实际等了 %v", d)
	}
}

// 没退出过时要真的等:收到结果就返回,不等满超时。
func TestWaitConsumerExitWaitsForResult(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ch := make(chan error, 1)
	go func() {
		time.Sleep(20 * time.Millisecond)
		ch <- nil
	}()
	start := time.Now()
	WaitConsumerExit(ch, false, 10*time.Second, log)
	if d := time.Since(start); d > time.Second {
		t.Fatalf("收到结果后应立即返回,实际等了 %v", d)
	}
}

// 真正的超时:渠道一直没消息时,按 timeout 告警返回(不能永久阻塞)。
func TestWaitConsumerExitTimesOut(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	ch := make(chan error, 1)
	start := time.Now()
	WaitConsumerExit(ch, false, 50*time.Millisecond, log)
	if d := time.Since(start); d < 40*time.Millisecond || d > time.Second {
		t.Fatalf("超时等待时长异常: %v", d)
	}
}
