// Command store 消费 kafka-seq,把消息落进 conv_msg,并对外提供历史查询。
//
// 它是形态 B 里的独立进程。形态 A 里这段逻辑直接跑在 core 里
// (见 cmd/core 的 store.enabled),两者用的是同一个 store.Consumer ——
// 部署形态不同,消费逻辑只有一份。
//
// 历史查询(HistoryService)和消费是两件事:消费者关掉时表照样能读,
// 所以这里两者独立启停,关停顺序也是先停 gRPC 再停消费。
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
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"

	"github.com/plsenp/linkx/conv"
	"github.com/plsenp/linkx/history"
	appconfig "github.com/plsenp/linkx/internal/config"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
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

	errCh := make(chan error, 2)
	go func() { errCh <- cons.Run(rootCtx) }()

	// ---- gRPC:历史查询 ----
	lis, err := net.Listen("tcp", cfg.GRPCListen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.GRPCListen, err)
	}
	gs := grpc.NewServer()
	histSvc, err := history.New(history.Config{
		Loader: st,
		Access: conv.NewStore(pool),
		Logger: log,
	})
	if err != nil {
		return err
	}
	historyv1.RegisterHistoryServiceServer(gs, histSvc)
	go func() {
		if err := gs.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("grpc: %w", err)
		}
	}()

	log.Info("store started", "topic", cfg.SeqTopic, "group", cfg.ConsumerGroup, "grpc", cfg.GRPCListen)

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

	// 关停:先停止接单(gRPC),再停消费。反过来的话,消费已经停了但查询
	// 还在进来,客户端会拿到一个「服务在、数据不更新」的假象。
	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()
	grpcDone := make(chan struct{})
	go func() { gs.GracefulStop(); close(grpcDone) }()
	select {
	case <-grpcDone:
	case <-shutdownCtx.Done():
		log.Warn("grpc graceful stop timed out, forcing")
		gs.Stop()
	}

	// 取消 ctx 让 PollFetches 返回。未提交的那一批会在下次启动时重新消费
	// —— 重复靠主键去重,不会丢。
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
	GRPCListen    string   `json:"grpc_listen"`
	PGDSN         string   `json:"pg_dsn"`
	KafkaBrokers  []string `json:"kafka_brokers"`
	SeqTopic      string   `json:"seq_topic"`
	ConsumerGroup string   `json:"consumer_group"`
	LogLevel      string   `json:"log_level"`

	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
}

func (c *config) setDefaults() error {
	if c.GRPCListen == "" {
		c.GRPCListen = ":9093"
	}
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
