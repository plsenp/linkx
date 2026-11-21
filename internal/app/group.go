package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"

	"google.golang.org/grpc"
)

// Result 是一个子系统的退出结果。
type Result struct {
	Name string
	Err  error
}

// FatalName 是「非子系统的致命事件」(例如 sequencer 放弃分区)在 WaitFirst
// 里使用的名字。cmd 据此决定日志措辞。
const FatalName = "fatal"

// IsShutdownErr 判断一个错误是否属于「正常关停」,不需要当作故障上报。
//
// 三类:
//   - context.Canceled:子系统看到了根 ctx 取消;
//   - grpc.ErrServerStopped:gRPC 在 Stop/GracefulStop 之后返回它(视版本而定);
//   - http.ErrServerClosed:http.Server.Shutdown 之后返回它。
func IsShutdownErr(err error) bool {
	if err == nil {
		return true
	}
	return errors.Is(err, context.Canceled) ||
		errors.Is(err, grpc.ErrServerStopped) ||
		errors.Is(err, http.ErrServerClosed)
}

// Group 管理一组并发子系统,并解决「启动了几个、关停时该等几个」的记账问题。
//
// 之前各 cmd 的写法是 make(chan error, N) + 手工维护 N;后来加了 admin、
// 冷读 HTTP 这些可选子系统,计数没有同步改 —— 关停时可能提前返回,
// 在 relay/consumer 还在跑的时候就关掉了它们依赖的 producer 与连接池。
// 这里把 pending 放进结构体:Go 一次记一次,等待方不需要知道有几类子系统。
//
// 容量约定:NewGroup 的 capacity 必须 >= 即将 Go 的次数。子系统退出时把结果
// 写进带缓冲的 channel;容量不够会让退出中的 goroutine 阻塞(进程仍会退出,
// 但日志可能缺失)。cmd 里按「主链路 + 可选子系统」给一个上界即可。
type Group struct {
	mu      sync.Mutex
	pending int
	ch      chan Result
}

// NewGroup 建一个组。capacity 必须 >= 随后 Go 的次数。
func NewGroup(capacity int) *Group {
	if capacity < 1 {
		capacity = 4
	}
	return &Group{ch: make(chan Result, capacity)}
}

// Go 启动一个子系统。只在启动阶段调用(单 goroutine)。
func (g *Group) Go(name string, fn func() error) {
	g.mu.Lock()
	g.pending++
	g.mu.Unlock()

	go func() {
		err := fn()
		g.ch <- Result{Name: name, Err: err}
	}()
}

// Pending 返回还没退出的子系统数。
func (g *Group) Pending() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.pending
}

// WaitFirst 阻塞到三件事之一:某个子系统退出、fatal 有值(ctx 结束返回
// ok=false)。返回值已经记账(pending 减一),调用方不需要再管。
//
// fatal 允许为 nil(没有额外致命通道的进程)。
func (g *Group) WaitFirst(ctx context.Context, fatal <-chan error) (Result, bool) {
	select {
	case r := <-g.ch:
		g.done()
		return r, true
	case err := <-fatal:
		return Result{Name: FatalName, Err: err}, true
	case <-ctx.Done():
		return Result{}, false
	}
}

// WaitRest 等剩下所有子系统退出,或 ctx 结束;返回第一个非「正常关停」的错误。
//
// 它只等**还没被 WaitFirst 消费掉**的子系统,不需要调用方记账 ——
// 这正是把计数放进 Group 的意义。
func (g *Group) WaitRest(ctx context.Context) error {
	var first error
	for {
		if g.Pending() == 0 {
			return first
		}
		select {
		case r := <-g.ch:
			g.done()
			if first == nil && !IsShutdownErr(r.Err) {
				first = r.Err
			}
		case <-ctx.Done():
			return first
		}
	}
}

func (g *Group) done() {
	g.mu.Lock()
	g.pending--
	g.mu.Unlock()
}

// GracefulStopGRPC 依次 GracefulStop 一组 gRPC server(可含 nil),超时则 Stop。
//
// 顺序是「先不让新请求进来,再等在途请求」——这正是 GracefulStop 的语义;
// 超时兜底是必要的:一个卡住的长流会让关停永远等下去,而进程超时被杀
// 会跳过所有收尾。
func GracefulStopGRPC(ctx context.Context, log *slog.Logger, servers ...*grpc.Server) {
	done := make(chan struct{})
	go func() {
		for _, s := range servers {
			if s != nil {
				s.GracefulStop()
			}
		}
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		log.Warn("grpc graceful stop timed out, forcing")
		for _, s := range servers {
			if s != nil {
				s.Stop()
			}
		}
	}
}
