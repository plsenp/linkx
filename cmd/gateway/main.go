// Command gateway 是长连接接入进程的入口。
//
// 它只做装配与生命周期:读配置、连消息服务、建 gateway.Server、等信号、优雅关停。
// 不连 Kafka、不连 NATS —— 那些都在 core 进程里。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/plsenp/linkx/gateway"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/messageclient"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "gateway.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("gateway stopped", "err", err)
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
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: appconfig.ParseLevel(cfg.LogLevel)}))
	slog.SetDefault(log)

	// 到消息服务的 gRPC 连接。它是长连接复用的,不是每客户端一条。
	mc, err := messageclient.Dial(cfg.CoreAddr)
	if err != nil {
		return err
	}
	defer mc.Close()

	// Serve 用可取消的根 ctx;信号不直接取消它,否则引擎会硬停、跳过优雅排空。
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv, err := gateway.New(rootCtx, gateway.Config{
		Listen:         cfg.Listen,
		Auth:           gateway.StaticTokens(cfg.Tokens),
		Sender:         mc,
		SendTimeout:    cfg.SendTimeout.Std(),
		AuthTimeout:    cfg.AuthTimeout.Std(),
		MaxUnauth:      cfg.MaxUnauth,
		MaxUnauthPerIP: cfg.MaxUnauthPerIP,
		Logger:         log,
	})
	if err != nil {
		return err
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(rootCtx) }()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("gateway started", "listen", cfg.Listen, "core", cfg.CoreAddr)

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Warn("graceful shutdown incomplete, forcing close", "err", err)
	}
	cancel()
	if err := <-errCh; err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	authed, sent, failed := srv.Stats()
	log.Info("gateway stopped", "authed", authed, "sent", sent, "failed", failed)
	return nil
}

// ---- 配置 ----

type config struct {
	Listen string `json:"listen"`
	// CoreAddr 是消息服务的 gRPC 地址。形态 A 指向 core 进程,形态 B 指向 ingress 服务。
	CoreAddr string           `json:"core_addr"`
	Tokens   map[string]int64 `json:"tokens"`

	SendTimeout     appconfig.Duration `json:"send_timeout"`
	AuthTimeout     appconfig.Duration `json:"auth_timeout"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
	MaxUnauth       int                `json:"max_unauth"`
	MaxUnauthPerIP  int                `json:"max_unauth_per_ip"`
	LogLevel        string             `json:"log_level"`
}

func (c *config) setDefaults() error {
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.AuthTimeout <= 0 {
		c.AuthTimeout = appconfig.Duration(10 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if c.CoreAddr == "" {
		return errors.New("core_addr 不能为空")
	}
	if len(c.Tokens) == 0 {
		// 空 token 表意味着没人能认证成功,起服务没有意义。
		return errors.New("tokens 不能为空")
	}
	return nil
}
