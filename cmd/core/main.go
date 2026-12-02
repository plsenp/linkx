// Command core 是形态 A 的核心进程:ingress + conv + sequencer + history +
// store + pusher 打包在一个进程里,对网关与业务后端暴露 IngressService、
// ConvService、HistoryService、ReadService、ProfileService。store 与 pusher
// 都可以用各自的 enabled 关掉,推给形态 B 的独立进程(cmd/store、cmd/pusher)。
//
// pusher 是唯一需要 Redis 的子系统(读在线状态)。它默认开启 —— 形态 A 的
// 完整链路需要它,而「推送静默失效」比「启动失败」难查得多,所以
// redis.addr 缺失时直接拒绝启动;确定不推送的部署显式置 pusher.enabled=false。
//
// 启动顺序:sequencer 先起(开始消费 raw),再起 gRPC(开始接单)。
// 关停顺序反过来:先停 gRPC(不再接新消息),等在途请求完成,再停 sequencer
// (做最终快照),最后 cancel 掉 relay / store / pusher 这些下游消费者。
//
// 与 cmd/ingress 重复的部分(配置形状、入口服务装配)分别在
// internal/wire.EntrySettings 与 internal/wire.NewEntry;进程骨架在
// internal/app。本文件只保留「形态 A」特有的东西:内嵌 sequencer/store/
// pusher 的装配与顺序。
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/plsenp/linkx/internal/app"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/pusher"
	"github.com/plsenp/linkx/internal/sequencer/adapter/natsreply"
	"github.com/plsenp/linkx/internal/sequencer/adapter/pgstore"
	"github.com/plsenp/linkx/internal/wire"
	"github.com/plsenp/linkx/internal/wire/seqrun"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "core.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("core stopped", "err", err)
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
	// 根 ctx 只由关停流程取消;信号不直接取消它,否则引擎会硬停。
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 可观测性三件套:日志(带 trace_id)/ 指标端点 / trace provider。
	rt, log, err := app.InitObs(rootCtx, "linkx-core", cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()

	// ---- PG:sequencer 的检查点、去重段,以及入口服务的会话/消息 ----
	pool, err := app.OpenPG(rootCtx, cfg.PGDSN)
	if err != nil {
		return err
	}
	defer pool.Close()

	// ---- NATS:sequencer 回 seq 给 ingress ----
	nc, err := app.ConnectNATS(cfg.NATSURL, "linkx-core")
	if err != nil {
		return err
	}
	defer nc.Close()

	// 入口服务的装配与 cmd/ingress 完全一致(校验/会话/历史/已读/relay/
	// 管理查询/冷读)。回执复用上面这条 NATS 连接:它们是同一个进程、
	// 同一套重连策略,没必要再开一条。
	entryCfg := cfg.EntrySettings.Runtime()
	entryCfg.Receipts = nc
	entryCfg.Obs = rt
	entry, err := wire.NewEntry(rootCtx, entryCfg, pool, log)
	if err != nil {
		return err
	}
	defer func() { _ = entry.Close() }()

	// ---- sequencer:每个 raw 分区一个 worker ----
	runner, err := seqrun.NewRunner(cfg.Kafka, cfg.Sequencer,
		wire.StageMetrics(rt.Metrics(), "sequencer_stage_seconds",
			"定序引擎各阶段耗时(prefetch/process/snapshot/total)。"),
		cfg.SessionTimeout.Std(), cfg.Kafka.ProducerLinger(),
		pgstore.New(pool), natsreply.New(nc), log)
	if err != nil {
		return err
	}

	// sequencer 业务指标。与 cmd/sequencer 共用一份注册代码(形态 A/B 的
	// 指标名与 help 必须逐字一致,否则告警规则会在形态切换后静默失效)。
	seqrun.RegisterSequencerMetrics(rt.Metrics(), runner.Stats)

	// sequencer 放弃分区后内存状态已不可信,必须让整个进程退出。
	// 这里不 panic(那会跳过所有收尾),而是走正常关停再返回错误。
	fatalCh := make(chan error, 1)
	runner.OnFatal = func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}

	storeOn := cfg.storeOn()
	pusherOn := cfg.pusherOn()

	// 子系统:sequencer、gRPC、relay,以及可选的 admin / 冷读 HTTP /
	// store / pusher。容量给上界,计数由 Group 负责。
	g := app.NewGroup(8)
	g.Go("sequencer", func() error { return runner.Run(rootCtx) })
	// 入口公共子系统(grpc/relay/admin/cold-http)的注册只有一份实现,
	// 见 wire.Entry.Subsystems —— core 与 ingress 不再各写一遍。
	for _, sub := range entry.Subsystems(rootCtx) {
		g.Go(sub.Name, sub.Run)
	}

	// ---- store:消费 kafka-seq 落库 ----
	//
	// 形态 A 里它和 sequencer 同进程,但消费组必须不同 —— 共用会让两个
	// 消费者互相抢分区,各拿一半,两边都缺数据。
	if storeOn {
		// 装配与 cmd/store(形态 B)共用 wire 的一份实现。
		cons, err := wire.NewStoreConsumer(wire.StoreConsumerConfig{
			Metrics: rt.Metrics(),
			Brokers: cfg.Kafka.Brokers,
			Topic:   cfg.Kafka.SeqTopic,
			Group:   cfg.storeGroup(),
			Store:   entry.MsgStore(),
			Logger:  log,
		})
		if err != nil {
			return err
		}
		defer cons.Close()
		g.Go("store", func() error { return cons.Run(rootCtx) })

		wire.RegisterStoreMetrics(rt.Metrics(), cons.Stats)
		wire.RegisterIngressMetrics(rt.Metrics(), entry.IngressStats)
		wire.RegisterConvMetrics(rt.Metrics(), entry.RelayStats)
		// 三组 lag:core 内嵌 store/pusher,sequencer 是独立组。
		stopLag := wire.StartKafkaLagReporter(rootCtx, cfg.Kafka.Brokers,
			[]string{cfg.storeGroup(), cfg.pusherGroup(), cfg.Kafka.ConsumerGroup},
			rt.Metrics(), 15*time.Second, log)
		defer stopLag()
	} else {
		log.Warn("store 已关闭:kafka-seq 不会有消费者,消息历史不会落库")
	}

	// ---- pusher:消费 kafka-seq 推给在线用户 ----
	//
	// 消费组必须与 sequencer、store 都不同。它只读在线状态(HVALS),
	// 不做 HEXPIRE 探针:那是写端(网关)的能力校验,读端连 HGETALL 都不写,
	// Redis 版本不够也照样能读。
	//
	// 装配与 cmd/pusher(形态 B)共用 wire.NewPusher:回执 subject、指标、
	// 成员缓存这些曾经在两份装配里漂移过。回执复用 core 已有的 NATS 连接。
	var fan *pusher.Fanout
	if pusherOn {
		// 收件人来自 entry.ConvStore():校验读的状态、ConvService 写的状态、
		// 推送算收件人用的状态,是同一份。
		pr, err := wire.NewPusher(wire.PusherConfig{
			Brokers: cfg.Kafka.Brokers,
			Topic:   cfg.Kafka.SeqTopic,
			Group:   cfg.pusherGroup(),
			Redis:   cfg.Redis,
			Members: conv.NewMemberSource(entry.ConvStore(), conv.CacheConfig{
				Enabled:    cfg.Pusher.MemberCache.Enabled,
				TTL:        cfg.Pusher.MemberCache.TTL.Std(),
				MaxEntries: cfg.Pusher.MemberCache.MaxEntries,
				MaxUIDs:    cfg.Pusher.MemberCache.MaxUIDs,
			}, log),
			Fanout: pusher.Config{
				LookupBatch:       cfg.Pusher.LookupBatch,
				LookupConcurrency: cfg.Pusher.LookupConcurrency,
				PushTimeout:       cfg.Pusher.PushTimeout.Std(),
				RouteTimeout:      cfg.Pusher.RouteTimeout.Std(),
				RetryBudget:       cfg.Pusher.RetryBudget.Std(),
				PushBudget:        cfg.Pusher.PushBudget.Std(),
				MaxPollRecords:    cfg.Pusher.MaxPollRecords,
				Logger:            log,
			},
			DialOptions: append(cfg.Auth.DialOptions(), rt.DialOptions()...),
			Receipts:    nc, // 复用 core 的 NATS 连接,不再开一条
			NATSURL:     cfg.NATSURL,
			Logger:      log,
			Metrics:     rt.Metrics(),
		})
		if err != nil {
			return err
		}
		defer pr.Close()
		fan = pr.Fanout
		g.Go("pusher", func() error { return pr.Consumer.Run(rootCtx) })
	}

	log.Info("core started",
		"grpc", cfg.GRPCListen, "raw_topic", cfg.Kafka.RawTopic, "seq_topic", cfg.Kafka.SeqTopic,
		"validation", cfg.Validation.On(), "store", storeOn, "pusher", pusherOn,
		"redis", cfg.Redis.Addr, "cold", cfg.ObjectStore.Endpoint != "")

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
		runErr = fmt.Errorf("subsystem %s exited: %w", r.Name, r.Err)
	}

	// 关停顺序:先停止接单 → 停在途投递 → 停在途事件 → 停 sequencer。
	// 序列本身在 wire.ShutdownEntry(core/ingress 共用,顺序踩过坑,不再各写一份)。
	// runner.Close 放在 beforeCancel:它要在根 ctx 取消之前做最终快照。
	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()
	if err := wire.ShutdownEntry(shutdownCtx, log, g, entry,
		func(ctx context.Context) { runner.Close(ctx) }, cancel); runErr == nil && err != nil {
		runErr = err
	}

	// 与 cmd/pusher 对齐的收尾统计:推送量与放弃量在这里最有用,
	// dead 增长说明有批次超了重试预算,消息在 conv_msg 里但没推出去。
	if fan != nil {
		s := fan.Stats()
		log.Info("pusher stats",
			"messages", s.Messages, "batches", s.Batches, "recipients", s.Recipients,
			"delivered", s.Delivered, "failed", s.Failed, "offline", s.Offline,
			"no_route", s.NoRoute, "push_errors", s.PushErrors,
			"route_errors", s.RouteErrors, "dead", s.Dead, "invalid", s.Invalid)
	}

	log.Info("core stopped")
	return runErr
}

// ---- 配置 ----

// config 是「入口服务」公共配置 + core 特有的内嵌子系统配置。
//
// 公共部分(wire.EntrySettings)与 cmd/ingress 共用:grpc_listen、pg_dsn、
// nats_url、kafka_*、auth、validation、redis、object_store、cold_http、
// 各超时与撤回窗口。这里只加内嵌 sequencer/store/pusher 的开关与调参。
type config struct {
	wire.EntrySettings

	// Obs 是可观测性配置(日志/指标/trace),默认全关,逐进程按需打开。
	Obs obs.Settings `json:"obs"`

	// SessionTimeout 是 sequencer 消费组的会话超时。
	SessionTimeout appconfig.Duration `json:"session_timeout"`

	// Sequencer 是内嵌定序引擎的调参块;独立部署的 cmd/sequencer 用同一份。
	Sequencer wire.SequencerTuning `json:"sequencer"`

	Store struct {
		// 默认开启:核心链路跑通比「省一个消费者」重要。
		Enabled       *bool  `json:"enabled"`
		ConsumerGroup string `json:"consumer_group"`
	} `json:"store"`

	Pusher struct {
		// 默认开启。redis.addr 缺失时启动直接失败(见 setDefaults),
		// 而不是静默不推 —— 推送失效的表象是「用户收不到消息」,在
		// 用户侧,比启动失败晚发现得多。
		Enabled *bool `json:"enabled"`
		// ConsumerGroup 必须与 sequencer、store 都不同。
		ConsumerGroup string `json:"consumer_group"`
		// LookupBatch 是一次 Redis pipeline 查多少个 uid。
		LookupBatch int `json:"lookup_batch"`
		// LookupConcurrency 是同时查几片,默认 4。配成 1 即退化为串行。
		LookupConcurrency int `json:"lookup_concurrency"`
		// PushTimeout 是单次 Push RPC 的超时。
		PushTimeout appconfig.Duration `json:"push_timeout"`
		// RouteTimeout 是查成员 + 查在线的时间预算。
		RouteTimeout appconfig.Duration `json:"route_timeout"`
		// RetryBudget 是一批记录放弃前允许重试多久。必须小于 kafka 的
		// max.poll.interval.ms(默认 5m),否则退避期间会被踢出消费组。
		RetryBudget appconfig.Duration `json:"retry_budget"`
		// PushBudget 是一批记录推送阶段(含重试)的总时限,默认 30s。
		// 超时后放弃本批剩余推送并提交:消息仍在 conv_msg,客户端重连能拉到。
		PushBudget appconfig.Duration `json:"push_budget"`
		// MaxPollRecords 是单次 poll 最多取多少条,默认 500。
		MaxPollRecords int `json:"max_poll_records"`
		// MemberCache 是群成员列表缓存。默认开;失效靠会话事件驱动,
		// TTL 只是兜底(见 internal/conv/membercache.go 的包注释)。
		MemberCache struct {
			Enabled    *bool              `json:"enabled"`
			TTL        appconfig.Duration `json:"ttl"`
			MaxEntries int                `json:"max_entries"`
			MaxUIDs    int                `json:"max_uids"`
		} `json:"member_cache"`
	} `json:"pusher"`
}

func (c *config) setDefaults() error {
	// 入口服务公共默认值 + 公共必填校验(pg_dsn / kafka_brokers / auth)。
	if err := c.EntrySettings.SetDefaults(); err != nil {
		return err
	}
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = appconfig.Duration(10 * time.Second)
	}
	c.Sequencer.SetDefaults()

	// 老配置里的 log_level / instance_id 继续生效:obs 没显式配置时沿用它们。
	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	if c.Obs.Instance == "" {
		c.Obs.Instance = c.InstanceID
	}
	c.Obs.SetDefaults("linkx-core")

	if c.Pusher.LookupBatch <= 0 {
		c.Pusher.LookupBatch = 500
	}
	if c.Pusher.LookupConcurrency <= 0 {
		c.Pusher.LookupConcurrency = 4
	}
	if c.Pusher.PushTimeout <= 0 {
		c.Pusher.PushTimeout = appconfig.Duration(3 * time.Second)
	}
	if c.Pusher.RouteTimeout <= 0 {
		c.Pusher.RouteTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.Pusher.RetryBudget <= 0 {
		c.Pusher.RetryBudget = appconfig.Duration(2 * time.Minute)
	}
	if c.Pusher.PushBudget <= 0 {
		c.Pusher.PushBudget = appconfig.Duration(30 * time.Second)
	}
	if c.Pusher.MaxPollRecords <= 0 {
		c.Pusher.MaxPollRecords = 500
	}

	// 内嵌 sequencer 需要的额外字段(instance_id 等)。
	if err := c.Kafka.ValidateSequencer(); err != nil {
		return err
	}

	// store 与 pusher 读同一个 topic(kafka-seq)。消费组相同会让两个消费者
	// 分摊分区、各缺一半、且谁都不报错 —— 必须在启动时挡住。默认值不同,
	// 但配置可以覆盖(比如从形态 B 的配置里复制粘贴时)。
	//
	// 形态 B 里这两个消费者在不同进程,单进程看不到对方,只能靠部署模板与
	// e2e 保证;形态 A 是唯一能在代码里兜住的机会。
	if c.storeOn() && c.pusherOn() {
		if err := wire.ValidateConsumerGroups(
			wire.ConsumerGroup{Role: "store", Group: c.storeGroup()},
			wire.ConsumerGroup{Role: "pusher", Group: c.pusherGroup()},
		); err != nil {
			return err
		}
	}

	// 内嵌 pusher 要调网关的推送服务,所以也要出站凭据;
	// 关掉 pusher 的部署(形态 B 的 core)不该被迫配一个用不上的令牌。
	if c.pusherOn() {
		if err := c.Auth.ValidateOutbound(); err != nil {
			return err
		}
	}
	// 默认开启的子系统,缺依赖就拒绝启动。宁可失败得早、失败得响:
	// 「推送不工作」的表象是用户收不到消息,等用户报障已经太晚。
	if c.pusherOn() && c.Redis.Addr == "" {
		return fmt.Errorf("redis.addr 不能为空:pusher 默认开启,需要读在线状态;" +
			"不推送的部署请显式置 pusher.enabled = false")
	}
	return nil
}

// storeOn 表示是否在 core 里跑 store 消费者。默认开启 —— 形态 A 的完整链路
// 需要它,关掉只适用于「store 单独部署」的形态 B。
func (c *config) storeOn() bool {
	return c.Store.Enabled == nil || *c.Store.Enabled
}

func (c *config) storeGroup() string {
	if c.Store.ConsumerGroup != "" {
		return c.Store.ConsumerGroup
	}
	return "linkx-store"
}

// pusherOn 表示是否在 core 里跑推送消费者。默认开启 —— 形态 A 的完整链路
// 需要它;关掉只适用于推送单独部署的形态 B。
func (c *config) pusherOn() bool {
	return c.Pusher.Enabled == nil || *c.Pusher.Enabled
}

func (c *config) pusherGroup() string {
	if c.Pusher.ConsumerGroup != "" {
		return c.Pusher.ConsumerGroup
	}
	return "linkx-pusher"
}
