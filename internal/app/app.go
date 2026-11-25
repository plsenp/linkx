// Package app 是两个以上进程入口共用的启动/关停骨架。
//
// 它只放「所有进程都一样」的东西:日志初始化、PG/NATS 连接、信号、子系统的
// 启动与等待记账、gRPC 优雅关停。业务装配(装哪些服务)在 internal/wire。
//
// 为什么不把这些放进各 cmd:cmd/core 与 cmd/ingress 是同一个程序的两种
// 进程边界,它们的启动/关停逻辑必须逐字一致 —— 抄两份时第一份改了
// 第二份忘改的表现是「形态 B 关停少等一个 consumer」,而这种 bug
// 只会在发布时暴露。
package app

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"

	"github.com/plsenp/linkx/internal/obs"
)

// NewLogger 按配置级别建文本 logger,并设为默认。
//
// 保留这个入口是给「没有接 obs 的辅助进程」用的(authmock/media 等);
// 接了 obs.Setup 的进程应从 Runtime.Log() 取 logger,那个 handler 会
// 自动带 trace_id。
func NewLogger(level string) *slog.Logger {
	log := obs.NewLogger(obs.LogsConfig{Level: level, Format: "text"})
	slog.SetDefault(log)
	return log
}

// OpenPG 建连接池并 Ping。Ping 是必要的:pgxpool.New 是惰性的,
// 不 Ping 的话「PG 连不上」会延迟到第一条业务查询才暴露。
func OpenPG(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pg: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("pg ping: %w", err)
	}
	return pool, nil
}

// ConnectNATS 连 NATS。重连参数固定为「无限重连 + 1s 间隔」:
// 业务侧把这当作「长期可能抖动的通道」,启动时连不上才是致命错误。
func ConnectNATS(url, name string) (*nats.Conn, error) {
	nc, err := nats.Connect(url,
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("nats %s: %w", url, err)
	}
	return nc, nil
}

// NotifySignals 返回「收到 SIGINT/SIGTERM 时取消」的 ctx。
//
// 注意它只用于**决定开始关停**,不直接取消业务根 ctx:
// 根 ctx 一取消,sequencer 之类的组件会硬停(跳过最终快照),那不是要的语义。
func NotifySignals() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
}

// WaitConsumerExit 等「单消费者进程」的消费循环退出,超过 timeout 只告警。
//
// alreadyExited 为 true 表示调用方**已经**从同一个 channel 收过了结果 ——
// 这时不能再等一次:channel 只有一次发送,第二次等待必然走超时分支,表现
// 为正常退出也要空等满 ShutdownTimeout,并打出「did not stop in time」的
// 假告警(排查关停问题时非常有误导性)。
//
// 抽成函数而不是在两个 cmd 里各写一段 select,就是为了让这条性质可测:
// 它不依赖信号、不依赖 Kafka,一个假 channel 就能钉住。
func WaitConsumerExit(ch <-chan error, alreadyExited bool, timeout time.Duration, log *slog.Logger) {
	if alreadyExited {
		return
	}
	select {
	case <-ch:
	case <-time.After(timeout):
		log.Warn("consumer did not stop in time")
	}
}
