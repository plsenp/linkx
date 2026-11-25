package wire

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/plsenp/linkx/internal/app"
)

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// fakeEntry 记录冷读 HTTP 的停止时机;gRPC server 用两个未 Serve 的实例
// (GracefulStop 对非 serving server 立即返回)。
type fakeEntry struct {
	mu    sync.Mutex
	order *[]string
}

func (f *fakeEntry) GRPCServer() *grpc.Server  { return grpc.NewServer() }
func (f *fakeEntry) AdminServer() *grpc.Server { return nil }
func (f *fakeEntry) ShutdownColdHTTP(context.Context) error {
	f.mu.Lock()
	*f.order = append(*f.order, "cold-http")
	f.mu.Unlock()
	return nil
}

// 关停顺序是"曾经出过真机 bug"的那条:gRPC 先停、冷读 HTTP 必须在
// WaitRest 之前停、beforeCancel 必须早于 cancel、cancel 之后才等子系统。
//
// 反向验证:把 ShutdownColdHTTP 挪到 WaitRest 之后,子系统在 ctx 取消前
// 永远不退出,这个测试会超时变红(真实部署里的表现就是关停卡死)。
func TestShutdownEntryOrder(t *testing.T) {
	var (
		mu    sync.Mutex
		order []string
	)
	record := func(s string) {
		mu.Lock()
		order = append(order, s)
		mu.Unlock()
	}

	// rootCtx 是"进程根 ctx"(由 ShutdownEntry 的 cancel 参数取消);
	// shutdownCtx 是关停的等待预算,二者必须分开 —— 这正是真实 cmds 的形态。
	rootCtx, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()
	shutdownCtx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()

	g := app.NewGroup(2)
	// 子系统只在根 ctx 取消后退出:用来证明 WaitRest 发生在 cancel 之后,
	// 且 beforeCancel 发生在 cancel 之前。
	g.Go("consumer", func() error {
		<-rootCtx.Done()
		record("subsystem-exit")
		return nil
	})

	trackedCancel := func() {
		record("cancel")
		rootCancel()
	}

	f := &fakeEntry{order: &order}
	err := ShutdownEntry(shutdownCtx, quietLog(), g, f, func(context.Context) {
		record("before-cancel")
	}, trackedCancel)
	if err != nil {
		t.Fatalf("ShutdownEntry: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	want := []string{"cold-http", "before-cancel", "cancel", "subsystem-exit"}
	if len(order) != len(want) {
		t.Fatalf("order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("order = %v, want %v", order, want)
		}
	}
}

// WaitRest 收集到的第一个非正常关停错误必须原样返回(由调用方决定进程退出码)。
func TestShutdownEntryPropagatesSubsystemError(t *testing.T) {
	_, rootCancel := context.WithCancel(context.Background())
	defer rootCancel()
	shutdownCtx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer scancel()

	g := app.NewGroup(1)
	g.Go("boom", func() error { return errShutdownBoom })

	err := ShutdownEntry(shutdownCtx, quietLog(), g, &fakeEntry{order: new([]string)}, nil, rootCancel)
	if err == nil || err.Error() != errShutdownBoom.Error() {
		t.Fatalf("err = %v, want %v", err, errShutdownBoom)
	}
}

var errShutdownBoom = &boomError{}

type boomError struct{}

func (*boomError) Error() string { return "subsystem exploded" }
