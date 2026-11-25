// Command store 消费 kafka-seq,把消息落进 conv_msg。它是形态 B 里的
// 独立落库进程;形态 A 里这段逻辑跑在 core 里(store.enabled),用的是
// 同一个 store.Consumer —— 部署形态不同,落库逻辑只有一份。
//
// 它不再对外暴露端口。历史查询由 cmd/ingress 提供:gateway 只有一个
// core_addr,IngressService 与 HistoryService 共用一条 gRPC 连接,这个
// 地址落在 ingress 进程上 —— store 进程挂一个没人调用的查询端口只会让
// 「到底查哪个地址」多一种歧义。
//
// 注意消费组必须与 sequencer、pusher 都不同。共用一个组会让消费者互相
// 抢分区:每个都只拿到一部分,全都缺数据。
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

	"github.com/plsenp/linkx/internal/app"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/store"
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
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt, err := obs.Setup(rootCtx, cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()
	rt.RunHTTP()
	log := rt.Log()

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

	// 业务计数:用已有 Stats() 回调暴露,不在落库热路径加埋点。
	mx := rt.Metrics()
	mx.CounterFunc("store_stored_total", "落库成功的记录数。",
		func() float64 { return float64(cons.Stats().Stored) })
	mx.CounterFunc("store_duplicates_total", "主键去重吸收的重复记录数(offset 提交失败/重启的信号)。",
		func() float64 { return float64(cons.Stats().Duplicates) })
	mx.CounterFunc("store_invalid_total", "畸形记录数(上游 bug 的信号)。",
		func() float64 { return float64(cons.Stats().Invalid) })

	errCh := make(chan error, 1)
	go func() { errCh <- cons.Run(rootCtx) }()

	log.Info("store started", "topic", cfg.SeqTopic, "group", cfg.ConsumerGroup)

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var runErr error
	exited := false
	select {
	case err := <-errCh:
		// 消费者自己先退出了:errCh 只有一次发送,下面的等待必须跳过,
		// 否则会在正常退出路径上空等满 ShutdownTimeout 并打出假告警。
		exited = true
		if err != nil && !errors.Is(err, context.Canceled) {
			runErr = err
		}
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	// 取消 ctx 让 PollFetches 返回。未提交的那一批会在下次启动时重新消费
	// —— 重复靠主键去重,不会丢。
	cancel()
	app.WaitConsumerExit(errCh, exited, cfg.ShutdownTimeout.Std(), log)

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

	// Obs 是可观测性配置(日志/指标/trace)。
	Obs obs.Settings `json:"obs"`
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

	// 老配置里的 log_level 继续生效:obs 没显式配置时沿用。
	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	c.Obs.SetDefaults("linkx-store")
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
