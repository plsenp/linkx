// Command sequencer 是形态 B 里的定序进程:消费 raw,按分区单线程给会话内
// 消息分配 seq,写 kafka-seq,用 NATS 把 seq 回给 ingress 进程。
//
// 形态 A 里这段逻辑跑在 core 里(同一个 kafkarun.Runner),拆出来的意义是
// 按分区压力独立扩容:入口压力上涨时多起几个实例,NATS reply 的跨进程
// 链路与 core 内完全一致 —— subject 由 ingress 进程生成、写进 raw header,
// sequencer 只是照着回。
//
// 多实例部署时 instance_id 必须各不相同:它是静态成员 ID,重启后保住分区
// 归属、避免 rebalance。
//
// 任何 worker 放弃分区都意味着本实例的内存状态不可信,进程必须退出
// (fail-fast)。OnFatal 把错误送进 fatalCh,主循环按致命错误收尾 ——
// 与 cmd/core 的处理一致。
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
	"github.com/nats-io/nats.go"

	appconfig "github.com/plsenp/linkx/internal/config"
	seq "github.com/plsenp/linkx/sequencer"
	"github.com/plsenp/linkx/sequencer/adapter/kafkarun"
	"github.com/plsenp/linkx/sequencer/adapter/natsreply"
	"github.com/plsenp/linkx/sequencer/adapter/pgstore"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "sequencer.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("sequencer stopped", "err", err)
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

	// ---- PG:检查点、会话 seq、去重段 ----
	pool, err := pgxpool.New(rootCtx, cfg.PGDSN)
	if err != nil {
		return fmt.Errorf("pg: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(rootCtx); err != nil {
		return fmt.Errorf("pg ping: %w", err)
	}

	// ---- NATS:把 seq 回给 ingress 进程 ----
	nc, err := nats.Connect(cfg.NATSURL,
		nats.Name("linkx-sequencer"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	defer nc.Close()

	runner, err := kafkarun.NewRunner(kafkarun.Config{
		Brokers:        cfg.KafkaBrokers,
		Group:          cfg.ConsumerGroup,
		InstanceID:     cfg.InstanceID,
		RawTopic:       cfg.RawTopic,
		SeqTopic:       cfg.SeqTopic,
		Partitions:     cfg.PartitionCount,
		SessionTimeout: cfg.SessionTimeout.Std(),
		Worker: seq.Config{
			DedupWindow:      cfg.Sequencer.DedupWindow.Std(),
			SnapshotInterval: cfg.Sequencer.SnapshotInterval.Std(),
			ShutdownTimeout:  cfg.Sequencer.ShutdownTimeout.Std(),
			PersistTimeout:   cfg.Sequencer.PersistTimeout.Std(),
			MaxConvs:         cfg.Sequencer.MaxConvs,
			QueueBatches:     cfg.Sequencer.QueueBatches,
			EventDedupRetain: cfg.Sequencer.EventDedupRetain.Std(),
			Logger:           log,
		},
	}, pgstore.New(pool), natsreply.New(nc), log)
	if err != nil {
		return err
	}

	// worker 放弃分区后 Run 不会因此返回(其余分区还在跑),必须靠这个钩子
	// 把进程带下去。default 分支丢弃后续错误:进程已经在退了,原因记第一条。
	fatalCh := make(chan error, 1)
	runner.OnFatal = func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}

	errCh := make(chan error, 1)
	go func() { errCh <- runner.Run(rootCtx) }()

	log.Info("sequencer started",
		"raw", cfg.RawTopic, "seq", cfg.SeqTopic,
		"group", cfg.ConsumerGroup, "instance", cfg.InstanceID)

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var runErr error
	select {
	case err := <-errCh:
		if err != nil && !errors.Is(err, context.Canceled) {
			runErr = err
		}
	case err := <-fatalCh:
		runErr = fmt.Errorf("sequencer abandoned a partition: %w", err)
		log.Error("fatal sequencer error, shutting down", "err", err)
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	// Close 先停各 worker(producer 完成在途 ack、做最终快照),再关 consumer
	// 与 producer。Run 阻塞在 poll 循环上,client 关掉后返回 nil。
	runner.Close()

	// 等 Run 的 goroutine 退出,日志顺序才对,也不会留下仍在跑的 poll。
	cancel()
	select {
	case <-errCh:
	case <-time.After(cfg.ShutdownTimeout.Std()):
		log.Warn("runner did not stop in time")
	}

	log.Info("sequencer stopped")
	return runErr
}

// ---- 配置 ----

type config struct {
	PGDSN         string   `json:"pg_dsn"`
	NATSURL       string   `json:"nats_url"`
	KafkaBrokers  []string `json:"kafka_brokers"`
	RawTopic      string   `json:"raw_topic"`
	SeqTopic      string   `json:"seq_topic"`
	ConsumerGroup string   `json:"consumer_group"`
	InstanceID    string   `json:"instance_id"`
	// PartitionCount 是 raw/kafka-seq 的分区数,必须与 topic 实际分区数、
	// migrations/0002_seed_partitions.sql 的 seed 行数一致。启动时校验。
	PartitionCount int `json:"partition_count"`

	SessionTimeout  appconfig.Duration `json:"session_timeout"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
	LogLevel        string             `json:"log_level"`

	Sequencer struct {
		DedupWindow      appconfig.Duration `json:"dedup_window"`
		SnapshotInterval appconfig.Duration `json:"snapshot_interval"`
		ShutdownTimeout  appconfig.Duration `json:"shutdown_timeout"`
		PersistTimeout   appconfig.Duration `json:"persist_timeout"`
		MaxConvs         int                `json:"max_convs"`
		QueueBatches     int                `json:"queue_batches"`
		// EventDedupRetain 是事件持久去重表的保留期,默认 7 天。
		// 必须大于 outbox 的重试地平线(默认 24h),否则积压超过保留期的事件
		// 重投会拿到第二个 seq。配合 seq_evt_dedup 表使用。
		EventDedupRetain appconfig.Duration `json:"event_dedup_retain"`
	} `json:"sequencer"`
}

func (c *config) setDefaults() error {
	if c.NATSURL == "" {
		c.NATSURL = "nats://127.0.0.1:4222"
	}
	if c.RawTopic == "" {
		c.RawTopic = "raw"
	}
	if c.SeqTopic == "" {
		c.SeqTopic = "kafka-seq"
	}
	if c.ConsumerGroup == "" {
		c.ConsumerGroup = "linkx-sequencer"
	}
	if c.PartitionCount <= 0 {
		c.PartitionCount = 64
	}
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = appconfig.Duration(10 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.Sequencer.DedupWindow <= 0 {
		c.Sequencer.DedupWindow = appconfig.Duration(5 * time.Minute)
	}
	if c.Sequencer.SnapshotInterval <= 0 {
		c.Sequencer.SnapshotInterval = appconfig.Duration(4 * time.Second)
	}
	if c.Sequencer.ShutdownTimeout <= 0 {
		c.Sequencer.ShutdownTimeout = appconfig.Duration(10 * time.Second)
	}
	if c.Sequencer.PersistTimeout <= 0 {
		c.Sequencer.PersistTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.Sequencer.MaxConvs <= 0 {
		c.Sequencer.MaxConvs = 1 << 20
	}
	if c.Sequencer.QueueBatches <= 0 {
		c.Sequencer.QueueBatches = 256
	}
	if c.Sequencer.EventDedupRetain <= 0 {
		c.Sequencer.EventDedupRetain = appconfig.Duration(7 * 24 * time.Hour)
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if c.PGDSN == "" {
		return errors.New("pg_dsn 不能为空")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("kafka_brokers 不能为空")
	}
	if c.InstanceID == "" {
		// 静态成员 ID:重启后保持分区归属,避免触发 rebalance。
		// 多实例部署时必须各不相同。
		return errors.New("instance_id 不能为空")
	}
	return nil
}
