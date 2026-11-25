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
//
// 配置形状与装配(kafka 字段、sequencer 调参、runner 构造)来自
// internal/wire,与 cmd/core 的内嵌 sequencer 共用同一份,避免两处漂移。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/plsenp/linkx/internal/app"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/obs"
	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/plsenp/linkx/internal/sequencer/adapter/natsreply"
	"github.com/plsenp/linkx/internal/sequencer/adapter/pgstore"
	"github.com/plsenp/linkx/internal/wire"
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
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt, err := obs.Setup(rootCtx, cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()
	rt.RunHTTP()
	log := rt.Log()

	// ---- PG:检查点、会话 seq、去重段 ----
	pool, err := app.OpenPG(rootCtx, cfg.PGDSN)
	if err != nil {
		return err
	}
	defer pool.Close()

	// ---- NATS:把 seq 回给 ingress 进程 ----
	nc, err := app.ConnectNATS(cfg.NATSURL, "linkx-sequencer")
	if err != nil {
		return err
	}
	defer nc.Close()

	runner, err := wire.NewRunner(cfg.Kafka, cfg.Sequencer, cfg.SessionTimeout.Std(),
		pgstore.New(pool), natsreply.New(nc), log)
	if err != nil {
		return err
	}

	// sequencer 业务指标(与 cmd/core 内嵌版本一致)。
	sq := func(f func(seqStats) int64) func() float64 {
		return func() float64 { return float64(f(runner.Stats())) }
	}
	mx := rt.Metrics()
	mx.CounterFunc("sequencer_processed_total", "已定序的 raw 记录数。",
		sq(func(s seqStats) int64 { return s.Processed }))
	mx.CounterFunc("sequencer_duplicates_total", "去重命中的记录数(重发/重投)。",
		sq(func(s seqStats) int64 { return s.Duplicates }))
	mx.CounterFunc("sequencer_invalid_total", "畸形记录数(不占 seq)。",
		sq(func(s seqStats) int64 { return s.Invalid }))
	mx.CounterFunc("sequencer_snapshots_total", "成功持久化的快照数。",
		sq(func(s seqStats) int64 { return s.Snapshots }))
	mx.CounterFunc("sequencer_snapshot_failures_total", "失败的快照数(PG 抖动信号)。",
		sq(func(s seqStats) int64 { return s.SnapshotFailures }))
	mx.CounterFunc("sequencer_event_dedup_errors_total", "持久去重查询失败次数。",
		sq(func(s seqStats) int64 { return s.EventDedupErrors }))
	mx.GaugeFunc("sequencer_dedup_entries", "内存去重表条目数。",
		func() float64 { return float64(runner.Stats().DedupEntries) })
	mx.GaugeFunc("sequencer_inflight", "已 emit 未确认的 kafka-seq 记录数。",
		func() float64 { return float64(runner.Stats().Inflight) })

	// worker 放弃分区后 Run 不会因此返回(其余分区还在跑),必须靠这个钩子
	// 把进程带下去。default 分支丢弃后续错误:进程已经在退了,原因记第一条。
	fatalCh := make(chan error, 1)
	runner.OnFatal = func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}

	g := app.NewGroup(1)
	g.Go("sequencer", func() error { return runner.Run(rootCtx) })

	log.Info("sequencer started",
		"raw", cfg.Kafka.RawTopic, "seq", cfg.Kafka.SeqTopic,
		"group", cfg.Kafka.ConsumerGroup, "instance", cfg.Kafka.InstanceID)

	sigCtx, stop := app.NotifySignals()
	defer stop()

	var runErr error
	r, ok := g.WaitFirst(sigCtx, fatalCh)
	switch {
	case !ok:
		log.Info("signal received, draining")
	case r.Name == app.FatalName:
		runErr = fmt.Errorf("sequencer abandoned a partition: %w", r.Err)
		log.Error("fatal sequencer error, shutting down", "err", r.Err)
	case !app.IsShutdownErr(r.Err):
		runErr = fmt.Errorf("sequencer exited: %w", r.Err)
	}

	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()

	// Close 先停各 worker(producer 完成在途 ack、做最终快照),再关 consumer
	// 与 producer。ctx 是等最终快照的总预算,不是每个 worker 的预算。
	// Run 阻塞在 poll 循环上,client 关掉后返回 nil。
	runner.Close(shutdownCtx)

	// 等 Run 的 goroutine 退出,日志顺序才对,也不会留下仍在跑的 poll。
	cancel()
	if err := g.WaitRest(shutdownCtx); runErr == nil && err != nil {
		runErr = err
	}
	if g.Pending() > 0 {
		log.Warn("runner did not stop in time")
	}

	log.Info("sequencer stopped")
	return runErr
}

// ---- 配置 ----

// seqStats 是 Runner.Stats() 的返回类型别名,避免在配置区引入 seq 包名。
type seqStats = seq.Stats

type config struct {
	// Kafka 的字段平铺在顶层(kafka_brokers / raw_topic / ...),与旧格式一致。
	wire.Kafka

	PGDSN    string `json:"pg_dsn"`
	NATSURL  string `json:"nats_url"`
	LogLevel string `json:"log_level"`

	SessionTimeout  appconfig.Duration `json:"session_timeout"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`

	// Sequencer 调参块;与 cmd/core 共用同一份默认值。
	Sequencer wire.SequencerTuning `json:"sequencer"`

	// Obs 是可观测性配置(日志/指标/trace)。
	Obs obs.Settings `json:"obs"`
}

func (c *config) setDefaults() error {
	if c.NATSURL == "" {
		c.NATSURL = "nats://127.0.0.1:4222"
	}
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = appconfig.Duration(10 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	c.Kafka.SetDefaults()
	c.Sequencer.SetDefaults()

	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	if c.Obs.Instance == "" {
		c.Obs.Instance = c.Kafka.InstanceID
	}
	c.Obs.SetDefaults("linkx-sequencer")

	if c.PGDSN == "" {
		return errors.New("pg_dsn 不能为空")
	}
	// PartitionCount 必须与 topic 的实际分区数、migrations/0002 的 seed 行数
	// 一致 —— 三处不一致都会破坏「一个 conv 只落一个分区」。instance_id 缺失
	// 则每次重启都触发 rebalance。
	return c.Kafka.ValidateSequencer()
}
