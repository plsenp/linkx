// Command ingress 是形态 B 里的入口服务进程,也是网关 core_addr 指向的地方。
// 它对网关暴露两个服务,对业务后端暴露第三个:
//
//	IngressService  校验 → 写 raw → 等 seq(消息入口)
//	HistoryService  拉历史(gateway 用同一条 gRPC 连接调 Send 与历史)
//	ConvService     会话状态管理接口(建群 / 踢人 / 禁言 / 转让)+ relay
//
// 为什么三个服务挤在一个进程里,而不是「各拆各的」:
//
//   - 校验读 conv 状态,ConvService 写 conv 状态。同一进程意味着管理操作
//     返回时,后续消息的校验一定读到新状态 —— read-your-writes 不依赖
//     外部传播。relay 也在:它把 outbox 事件投到 raw,与 IngressService
//     共享同一个 raw producer 和 NATS 连接,分开部署只会多付两份连接
//     与两条跨进程路径,换不来任何独立扩容(三个都围绕 conv 状态,压力
//     同源)。
//   - gateway 只有一个 core_addr,IngressService 和 HistoryService 共用
//     一条 gRPC 连接。这个地址必须同时提供两个服务,所以 History 在这。
//     它是无状态读,水平扩容与 ingress 实例数一致 —— 这正是形态 B 需要
//     的方向:入口压力涨了就加 ingress 实例,而不是加一组新进程。
//
// History 不在这里强依赖 store 消费者:它直接读 PG 的 conv_msg,
// 消费者停了表照样能查,只是看不到最新落库的几条。
//
// 关停顺序:先停 gRPC(不再接新消息、不再受理管理操作)→ 停 relay
// (不再扫 outbox)→ 关 ingress 的 raw producer 与 NATS。请求内的投递
// 都是同步的(ProduceSync),关掉时不存在「已受理但没发出去」的记录。
//
// 装配细节在 internal/wire(与 cmd/core 共用同一份),进程骨架在
// internal/app;本文件只保留「形态 B 入口进程」特有的配置与生命周期顺序。
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"

	"github.com/plsenp/linkx/internal/app"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/wire"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "ingress.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("ingress stopped", "err", err)
		os.Exit(1)
	}
}

func run(path string) error {
	var cfg config
	if err := appconfig.Load(path, &cfg); err != nil {
		return err
	}
	if err := cfg.setDefaults(); err != nil {
		return err
	}
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt, err := obs.Setup(rootCtx, cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()
	rt.RunHTTP()
	log := rt.Log()

	pool, err := app.OpenPG(rootCtx, cfg.PGDSN)
	if err != nil {
		return err
	}
	defer pool.Close()

	// 校验、会话状态、历史、已读、relay、管理查询、冷读 —— 两个入口进程
	// 完全相同的装配在 wire 里,这里只需要决定它跑在哪个进程边界。
	entryCfg := cfg.EntrySettings.Runtime()
	entryCfg.Obs = rt
	entry, err := wire.NewEntry(rootCtx, entryCfg, pool, log)
	if err != nil {
		return err
	}
	defer func() { _ = entry.Close() }()

	// 子系统:gRPC、outbox relay,可选的管理查询与冷读 HTTP。
	// 计数由 app.Group 负责 —— 不再手写「等 2 个」这种会和实际子系统数漂移的常量。
	g := app.NewGroup(4)
	g.Go("grpc", entry.ServeGRPC)
	g.Go("relay", func() error { return entry.RelayRun(rootCtx) })
	if entry.HasAdmin() {
		g.Go("admin-grpc", entry.ServeAdmin)
	}
	if entry.HasColdHTTP() {
		g.Go("cold-http", entry.ServeColdHTTP)
	}

	log.Info("ingress started",
		"grpc", cfg.GRPCListen, "raw", cfg.RawTopic,
		"validation", cfg.Validation.On(), "cold", cfg.ObjectStore.Endpoint != "")

	sigCtx, stop := app.NotifySignals()
	defer stop()

	var runErr error
	r, ok := g.WaitFirst(sigCtx, nil)
	if !ok {
		log.Info("signal received, draining")
	} else if !app.IsShutdownErr(r.Err) {
		runErr = fmt.Errorf("subsystem %s exited: %w", r.Name, r.Err)
	}

	// 关停:gRPC 先停(不再接单)→ relay 停(不再扫 outbox)→ 关 producer。
	// relay 与 IngressService 共享 producer,关 producer 前必须等 relay 退出,
	// 这一步由下面 WaitRest 保证之后,deferred entry.Close() 才关 ingress。
	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()

	app.GracefulStopGRPC(shutdownCtx, log, entry.GRPCServer(), entry.AdminServer())
	// 冷读 HTTP 是子系统之一,但它只能靠 Shutdown 停下;必须在 WaitRest 之前停。
	if err := entry.ShutdownColdHTTP(shutdownCtx); err != nil {
		log.Warn("cold http shutdown", "err", err)
	}
	cancel()
	if err := g.WaitRest(shutdownCtx); runErr == nil && err != nil {
		runErr = err
	}
	if g.Pending() > 0 {
		log.Warn("subsystems did not stop in time", "pending", g.Pending())
	}

	log.Info("ingress stopped")
	return runErr
}

// ---- 配置 ----
//
// 入口进程的配置字段与 cmd/core 完全相同,统一在 wire.EntrySettings 里;
// 本进程没有额外配置项。
type config struct {
	wire.EntrySettings

	// Obs 是可观测性配置(日志/指标/trace)。
	Obs obs.Settings `json:"obs"`
}

func (c *config) setDefaults() error {
	if err := c.EntrySettings.SetDefaults(); err != nil {
		return err
	}
	// 老配置里的 log_level 继续生效:obs 没显式配置时沿用。
	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	c.Obs.SetDefaults("linkx-ingress")
	return nil
}
