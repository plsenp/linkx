// Command gateway 是长连接接入进程的入口。
//
// 它只做装配与生命周期:读配置、建 ingress、建 gateway.Server、等信号、优雅关停。
// 业务逻辑在 gateway 包,投递在 ingress 包。
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/plsenp/linkx/gateway"
	"github.com/plsenp/linkx/ingress"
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
	cfg, err := loadConfig(path)
	if err != nil {
		return err
	}
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: parseLevel(cfg.LogLevel)}))
	slog.SetDefault(log)

	ing, err := ingress.New(ingress.Config{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.RawTopic,
		NATSURL: cfg.NATSURL,
		Logger:  log,
	})
	if err != nil {
		return err
	}
	defer ing.Close()

	// Serve 用可取消的根 ctx;信号不直接取消它,否则引擎会硬停、跳过优雅排空。
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	srv, err := gateway.New(rootCtx, gateway.Config{
		Listen:         cfg.Listen,
		Auth:           gateway.StaticTokens(cfg.Tokens),
		Sender:         ing,
		SendTimeout:    time.Duration(cfg.SendTimeout),
		AuthTimeout:    time.Duration(cfg.AuthTimeout),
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
	log.Info("gateway started", "listen", cfg.Listen)

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	shutdownCtx, scancel := context.WithTimeout(context.Background(), time.Duration(cfg.ShutdownTimeout))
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

// duration 让 JSON 里可以写 "5s" 这种可读值,而不是纳秒整数。
type duration time.Duration

func (d *duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return errors.New(`时长必须写成字符串,例如 "5s"`)
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = duration(v)
	return nil
}

type config struct {
	Listen          string           `json:"listen"`
	KafkaBrokers    []string         `json:"kafka_brokers"`
	RawTopic        string           `json:"raw_topic"`
	NATSURL         string           `json:"nats_url"`
	Tokens          map[string]int64 `json:"tokens"`
	SendTimeout     duration         `json:"send_timeout"`
	AuthTimeout     duration         `json:"auth_timeout"`
	MaxUnauth       int              `json:"max_unauth"`
	MaxUnauthPerIP  int              `json:"max_unauth_per_ip"`
	LogLevel        string           `json:"log_level"`
	ShutdownTimeout duration         `json:"shutdown_timeout"`
}

func loadConfig(path string) (config, error) {
	var c config
	b, err := os.ReadFile(path)
	if err != nil {
		return c, fmt.Errorf("read config %s: %w", path, err)
	}
	if err := json.Unmarshal(b, &c); err != nil {
		return c, fmt.Errorf("parse config %s: %w", path, err)
	}
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.RawTopic == "" {
		c.RawTopic = "raw"
	}
	if c.NATSURL == "" {
		c.NATSURL = "nats://127.0.0.1:4222"
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = duration(5 * time.Second)
	}
	if c.AuthTimeout <= 0 {
		c.AuthTimeout = duration(10 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = duration(15 * time.Second)
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if len(c.KafkaBrokers) == 0 {
		return c, errors.New("kafka_brokers 不能为空")
	}
	if len(c.Tokens) == 0 {
		// 空 token 表意味着没人能认证成功,起服务没有意义。
		return c, errors.New("tokens 不能为空")
	}
	return c, nil
}

func parseLevel(s string) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
