// Command core 是形态 A 的核心进程:ingress + conv + sequencer + history +
// store + pusher 打包在一个进程里,对网关暴露 IngressService、ConvService、
// HistoryService。store 与 pusher 都可以用各自的 enabled 关掉,推给形态 B
// 的独立进程(cmd/store、cmd/pusher)。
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

	"github.com/redis/rueidis"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/clients/pushclient"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/presence"
	"github.com/plsenp/linkx/internal/pusher"
	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/plsenp/linkx/internal/sequencer/adapter/natsreply"
	"github.com/plsenp/linkx/internal/sequencer/adapter/pgstore"
	"github.com/plsenp/linkx/internal/store"
	"github.com/plsenp/linkx/internal/wire"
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
	rt, err := obs.Setup(rootCtx, cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()
	rt.RunHTTP()
	log := rt.Log()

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
	runner, err := wire.NewRunner(cfg.Kafka, cfg.Sequencer, cfg.SessionTimeout.Std(),
		pgstore.New(pool), natsreply.New(nc), log)
	if err != nil {
		return err
	}

	// sequencer 业务指标:处理量/去重/快照失败/事件去重降级。采样时读
	// Runner.Stats()(聚合在线 worker 的原子计数),不碰热路径。
	sq := func(f func(seq.Stats) int64) func() float64 {
		return func() float64 { return float64(f(runner.Stats())) }
	}
	mxs := rt.Metrics()
	mxs.CounterFunc("sequencer_processed_total", "已定序的 raw 记录数。",
		sq(func(s seq.Stats) int64 { return s.Processed }))
	mxs.CounterFunc("sequencer_duplicates_total", "去重命中的记录数(重发/重投)。",
		sq(func(s seq.Stats) int64 { return s.Duplicates }))
	mxs.CounterFunc("sequencer_invalid_total", "畸形记录数(不占 seq)。",
		sq(func(s seq.Stats) int64 { return s.Invalid }))
	mxs.CounterFunc("sequencer_snapshots_total", "成功持久化的快照数。",
		sq(func(s seq.Stats) int64 { return s.Snapshots }))
	mxs.CounterFunc("sequencer_snapshot_failures_total", "失败的快照数(PG 抖动信号)。",
		sq(func(s seq.Stats) int64 { return s.SnapshotFailures }))
	mxs.CounterFunc("sequencer_event_dedup_errors_total", "持久去重查询失败次数(>0 表示退化到内存窗口)。",
		sq(func(s seq.Stats) int64 { return s.EventDedupErrors }))
	mxs.GaugeFunc("sequencer_dedup_entries", "内存去重表条目数。",
		func() float64 { return float64(runner.Stats().DedupEntries) })
	mxs.GaugeFunc("sequencer_inflight", "已 emit 未确认的 kafka-seq 记录数。",
		func() float64 { return float64(runner.Stats().Inflight) })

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
	g.Go("grpc", entry.ServeGRPC)
	g.Go("relay", func() error { return entry.RelayRun(rootCtx) })
	if entry.HasAdmin() {
		g.Go("admin-grpc", entry.ServeAdmin)
	}
	if entry.HasColdHTTP() {
		g.Go("cold-http", entry.ServeColdHTTP)
	}

	// ---- store:消费 kafka-seq 落库 ----
	//
	// 形态 A 里它和 sequencer 同进程,但消费组必须不同 —— 共用会让两个
	// 消费者互相抢分区,各拿一半,两边都缺数据。
	if storeOn {
		cons, err := store.NewConsumer(store.ConsumerConfig{
			Brokers: cfg.Kafka.Brokers,
			Topic:   cfg.Kafka.SeqTopic,
			Group:   cfg.storeGroup(),
			Logger:  log,
		}, entry.MsgStore())
		if err != nil {
			return err
		}
		defer cons.Close()
		g.Go("store", func() error { return cons.Run(rootCtx) })

		mx := rt.Metrics()
		mx.CounterFunc("store_stored_total", "落库成功的记录数。",
			func() float64 { return float64(cons.Stats().Stored) })
		mx.CounterFunc("store_duplicates_total", "主键去重吸收的重复记录数。",
			func() float64 { return float64(cons.Stats().Duplicates) })
		mx.CounterFunc("store_invalid_total", "畸形记录数(上游 bug 的信号)。",
			func() float64 { return float64(cons.Stats().Invalid) })
	} else {
		log.Warn("store 已关闭:kafka-seq 不会有消费者,消息历史不会落库")
	}

	// ---- pusher:消费 kafka-seq 推给在线用户 ----
	//
	// 消费组必须与 sequencer、store 都不同。它只读在线状态(HVALS),
	// 不做 HEXPIRE 探针:那是写端(网关)的能力校验,读端连 HGETALL 都不写,
	// Redis 版本不够也照样能读。
	var fan *pusher.Fanout
	if pusherOn {
		rdb, err := rueidis.NewClient(rueidis.ClientOption{
			InitAddress: []string{cfg.Redis.Addr},
			Username:    cfg.Redis.Username,
			Password:    cfg.Redis.Password,
			SelectDB:    cfg.Redis.DB,
		})
		if err != nil {
			return fmt.Errorf("pusher: 连接 redis %s 失败: %w", cfg.Redis.Addr, err)
		}
		defer rdb.Close()

		reader, err := presence.NewReader(rdb, cfg.Redis.KeyPrefix)
		if err != nil {
			return err
		}
		pc := pushclient.New(log, append(cfg.Auth.DialOptions(), rt.DialOptions()...)...)
		defer pc.Close()

		// 收件人来自 convStore:校验读的状态、ConvService 写的状态、
		// 推送算收件人用的状态,是同一份。
		fan, err = pusher.NewFanout(conv.NewMemberSource(entry.ConvStore(), conv.CacheConfig{
			Enabled:    cfg.Pusher.MemberCache.Enabled,
			TTL:        cfg.Pusher.MemberCache.TTL.Std(),
			MaxEntries: cfg.Pusher.MemberCache.MaxEntries,
			MaxUIDs:    cfg.Pusher.MemberCache.MaxUIDs,
		}, log), reader, pc, pusher.Config{
			LookupBatch:       cfg.Pusher.LookupBatch,
			LookupConcurrency: cfg.Pusher.LookupConcurrency,
			PushTimeout:       cfg.Pusher.PushTimeout.Std(),
			RouteTimeout:      cfg.Pusher.RouteTimeout.Std(),
			RetryBudget:       cfg.Pusher.RetryBudget.Std(),
			Logger:            log,
		})
		if err != nil {
			return err
		}
		// 业务计数:fanout 已有 Stats(),回调暴露即可(采样时读原子计数)。
		pst := func(f func(pusher.Stats) int64) func() float64 {
			return func() float64 { return float64(f(fan.Stats())) }
		}
		mx := rt.Metrics()
		mx.CounterFunc("pusher_messages_total", "处理的消息数。", pst(func(s pusher.Stats) int64 { return s.Messages }))
		mx.CounterFunc("pusher_delivered_total", "成功推送的收件人次。", pst(func(s pusher.Stats) int64 { return s.Delivered }))
		mx.CounterFunc("pusher_failed_total", "推送失败人次。", pst(func(s pusher.Stats) int64 { return s.Failed }))
		mx.CounterFunc("pusher_offline_total", "收件人不在线的次数。", pst(func(s pusher.Stats) int64 { return s.Offline }))
		mx.CounterFunc("pusher_no_route_total", "收件人没有可用网关的次数。", pst(func(s pusher.Stats) int64 { return s.NoRoute }))
		mx.CounterFunc("pusher_dead_total", "超过重试预算被放弃的批次数。", pst(func(s pusher.Stats) int64 { return s.Dead }))

		// 已读回执的订阅也在这里:回执的推送路径与消息完全一致
		// (同一份 fanout、同一份 presence、同一批网关连接)。
		receiptHub, err := pusher.NewReceiptHub(pusher.ReceiptHubConfig{
			Conn: nc, Fan: fan, Logger: log,
		})
		if err != nil {
			return err
		}
		defer func() { _ = receiptHub.Close() }()

		pcons, err := pusher.NewConsumer(pusher.ConsumerConfig{
			Brokers: cfg.Kafka.Brokers,
			Topic:   cfg.Kafka.SeqTopic,
			Group:   cfg.pusherGroup(),
			Fanout:  fan,
			Logger:  log,
		})
		if err != nil {
			return err
		}
		defer pcons.Close()
		g.Go("pusher", func() error { return pcons.Run(rootCtx) })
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

	// 关停顺序:先停止接单,再停在途投递,最后停 sequencer。
	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()

	app.GracefulStopGRPC(shutdownCtx, log, entry.GRPCServer(), entry.AdminServer())
	// 冷读 HTTP 是子系统之一,但它只能靠 Shutdown 停下;必须在 WaitRest 之前停。
	if err := entry.ShutdownColdHTTP(shutdownCtx); err != nil {
		log.Warn("cold http shutdown", "err", err)
	}
	runner.Close(shutdownCtx)
	cancel()
	// 等剩余子系统确实退出,避免日志先于它们打印,也避免在它们还持有
	// producer/连接池时就 Close。WaitFirst 已经消费的那一个不会重复等。
	if err := g.WaitRest(shutdownCtx); runErr == nil && err != nil {
		runErr = err
	}
	if g.Pending() > 0 {
		log.Warn("subsystems did not stop in time", "pending", g.Pending())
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
