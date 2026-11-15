// Command store 消费 kafka-seq,把消息落进 conv_msg。
//
// 它是形态 B 里的独立进程。形态 A 里这段逻辑直接跑在 core 里
// (见 cmd/core 的 store.enabled),两者用的是同一个 store.Consumer ——
// 部署形态不同,消费逻辑只有一份。
//
// 注意消费组必须与 sequencer 不同。共用一个组会让两个消费者互相抢分区:
// store 拿到一半、sequencer 拿到另一半,两边都缺数据。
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

	"github.com/jackc/pgx/v5/pgxpool"

	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/store"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "store.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("store stopped", "err", err)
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

	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool, err := pgxpool.New(rootCtx, cfg.PGDSN)
	if err != nil {
		return fmt.Errorf("pg: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(rootCtx); err != nil {
		return fmt.Errorf("pg ping: %w", err)
	}

	st := store.New(pool)
	cons, err := store.NewConsumer(store.ConsumerConfig{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.SeqTopic,
		Group:   cfg.ConsumerGroup,
		Logger:  log,
	}, st)
	if err != nil {
		return err
	}
	defer cons.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- cons.Run(rootCtx) }()

	log.Info("store started", "topic", cfg.SeqTopic, "group", cfg.ConsumerGroup)

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var runErr error
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			runErr = err
		}
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	// 关停:取消 ctx 让 PollFetches 返回。未提交的那一批会在下次启动时
	// 重新消费 —— 重复靠主键去重,不会丢。
	cancel()
	select {
	case <-errCh:
	case <-time.After(cfg.ShutdownTimeout.Std()):
		log.Warn("consumer did not stop in time")
	}

	s := cons.Stats()
	log.Info("store stopped", "stored", s.Stored, "duplicates", s.Duplicates, "invalid", s.Invalid)
	return runErr
}

type config struct {
	PGDSN         string   `json:"pg_dsn"`
	KafkaBrokers  []string `json:"kafka_brokers"`
	SeqTopic      string   `json:"seq_topic"`
	ConsumerGroup string   `json:"consumer_group"`
	LogLevel      string   `json:"log_level"`

	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
}

func (c *config) setDefaults() error {
	if c.SeqTopic == "" {
		c.SeqTopic = "kafka-seq"
	}
	if c.ConsumerGroup == "" {
		c.ConsumerGroup = "linkx-store"
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.PGDSN == "" {
		return errors.New("pg_dsn 不能为空")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("kafka_brokers 不能为空")
	}
	return nil
}
