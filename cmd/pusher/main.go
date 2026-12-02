// Command pusher 消费 kafka-seq,把消息推给在线用户。
//
// 形态 A 里这段逻辑默认跑在 core 里(pusher.enabled,默认开),用的是同一个
// pusher.Consumer —— 部署形态不同,扇出逻辑只有一份。这个进程用于形态 B,
// 或者推送需要独立扩容的时候:把它单独起,同时把 core 的 pusher.enabled
// 置 false。两者不要同时开:消费组相同会互相分摊分区(没问题但没必要),
// 不同则每条消息推两遍(客户端按 (conv, seq) 去重,纯属浪费带宽)。
//
// 消费组必须与 sequencer、store 都不同。共用一个组会让它们互相抢分区,
// 每个都只拿到一部分,全都缺数据。
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/caller"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/pusher"
	"github.com/plsenp/linkx/internal/wire"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "pusher.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("pusher stopped", "err", err)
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

	rt, log, err := app.InitObs(rootCtx, "linkx-pusher", cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()

	// ---- PG:群成员 ----
	pool, err := app.OpenPG(rootCtx, cfg.PGDSN)
	if err != nil {
		return err
	}
	defer pool.Close()

	// ---- pusher:装配与 cmd/core(形态 A 内嵌)共用 wire 的一份实现 ----
	//
	// 回执订阅、网关连接池、在线状态读端、指标注册都收在 wire.NewPusher:
	// 这些曾经在两种形态里各写一份并漂移过。NATS 连接由它自建并负责关闭。
	pr, err := wire.NewPusher(wire.PusherConfig{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.SeqTopic,
		Group:   cfg.ConsumerGroup,
		Redis: wire.Redis{
			Addr:      cfg.Redis.Addr,
			Username:  cfg.Redis.Username,
			Password:  cfg.Redis.Password,
			DB:        cfg.Redis.DB,
			KeyPrefix: cfg.Redis.KeyPrefix,
		},
		Members: conv.NewMemberSource(conv.NewStore(pool), cfg.MemberCache.toConv(), log),
		Fanout: pusher.Config{
			LookupBatch:       cfg.LookupBatch,
			LookupConcurrency: cfg.LookupConcurrency,
			PushTimeout:       cfg.PushTimeout.Std(),
			RouteTimeout:      cfg.RouteTimeout.Std(),
			RetryBudget:       cfg.RetryBudget.Std(),
			PushBudget:        cfg.PushBudget.Std(),
			MaxPollRecords:    cfg.MaxPollRecords,
			Logger:            log,
		},
		DialOptions: append(cfg.Auth.DialOptions(), rt.DialOptions()...),
		NATSURL:     cfg.NATSURL,
		Logger:      log,
		Metrics:     rt.Metrics(),
	})
	if err != nil {
		return err
	}
	defer pr.Close()
	stopLag := wire.StartKafkaLagReporter(rootCtx, cfg.KafkaBrokers,
		[]string{cfg.ConsumerGroup}, rt.Metrics(), 15*time.Second, log)
	defer stopLag()

	errCh := make(chan error, 1)
	go func() { errCh <- pr.Consumer.Run(rootCtx) }()

	log.Info("pusher started",
		"topic", cfg.SeqTopic, "group", cfg.ConsumerGroup,
		"lookup_batch", cfg.LookupBatch, "lookup_concurrency", cfg.LookupConcurrency)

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

	// 关停:取消 ctx 让 PollFetches 返回。未提交的那一批下次启动会重推,
	// 客户端按 (conv, seq) 去重。
	cancel()
	app.WaitConsumerExit(errCh, exited, cfg.ShutdownTimeout.Std(), log)

	s := pr.Fanout.Stats()
	log.Info("pusher stopped",
		"messages", s.Messages, "batches", s.Batches, "recipients", s.Recipients,
		"delivered", s.Delivered, "failed", s.Failed, "offline", s.Offline,
		"no_route", s.NoRoute, "push_errors", s.PushErrors,
		"route_errors", s.RouteErrors, "dead", s.Dead, "invalid", s.Invalid)
	return runErr
}

// memberCacheConfig 是群成员缓存的容量与时效。零值用 DefaultCacheConfig。
type memberCacheConfig struct {
	// Enabled 用指针:缓存默认开(它不改语义,只省查询),但要能一键关掉 ——
	// 排查「推送推给了退群的人」时,第一个要排除的嫌疑就是它。
	Enabled    *bool              `json:"enabled"`
	TTL        appconfig.Duration `json:"ttl"`
	MaxEntries int                `json:"max_entries"`
	MaxUIDs    int                `json:"max_uids"`
}

func (c memberCacheConfig) toConv() conv.CacheConfig {
	return conv.CacheConfig{
		Enabled:    c.Enabled,
		TTL:        time.Duration(c.TTL),
		MaxEntries: c.MaxEntries,
		MaxUIDs:    c.MaxUIDs,
	}
}

type config struct {
	KafkaBrokers  []string `json:"kafka_brokers"`
	SeqTopic      string   `json:"seq_topic"`
	ConsumerGroup string   `json:"consumer_group"`
	PGDSN         string   `json:"pg_dsn"`
	// NATSURL 是已读回执事件的总线地址。必填:回执是尽力而为,但
	// 「连不上还假装在推」会让缺口无声存在 —— 起进程就失败比静默退化好。
	NATSURL string `json:"nats_url"`

	Redis struct {
		Addr      string `json:"addr"`
		Username  string `json:"username"`
		Password  string `json:"password"`
		DB        int    `json:"db"`
		KeyPrefix string `json:"key_prefix"`
	} `json:"redis"`

	// LookupBatch 是一次 Redis pipeline 查多少个 uid。
	LookupBatch int `json:"lookup_batch"`
	// LookupConcurrency 是同时查几片,默认 4。配成 1 即退化为串行。
	LookupConcurrency int `json:"lookup_concurrency"`
	// PushTimeout 是单次 Push RPC 的超时。
	PushTimeout appconfig.Duration `json:"push_timeout"`
	// RouteTimeout 是查成员 + 查在线的时间预算。
	RouteTimeout appconfig.Duration `json:"route_timeout"`
	// RetryBudget 是一批记录在路由失败时放弃重试前的总时限。
	// 与 max.poll.interval 无关(franz-go 没有这个配置,也不会因长时间
	// 不 poll 把成员踢出组);它只用来避免一个坏批次无限拖住分区。
	RetryBudget appconfig.Duration `json:"retry_budget"`
	// PushBudget 是一批记录推送阶段(含重试)的总时限,默认 30s。
	// 超时后放弃本批剩余推送并提交:消息仍在 conv_msg,客户端重连能拉到。
	PushBudget appconfig.Duration `json:"push_budget"`
	// MaxPollRecords 是单次 poll 最多取多少条,默认 500。
	MaxPollRecords  int                `json:"max_poll_records"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
	LogLevel        string             `json:"log_level"`

	MemberCache memberCacheConfig `json:"member_cache"`

	// Auth 是出站身份:pusher 调网关的 GatewayPushService 时用。
	Auth caller.Settings `json:"auth"`

	// Obs 是可观测性配置(日志/指标/trace)。
	Obs obs.Settings `json:"obs"`
}

func (c *config) setDefaults() error {
	if c.NATSURL == "" {
		return errors.New("nats_url 不能为空:已读回执事件经 NATS 发布,pusher 是订阅方")
	}
	if err := c.Auth.ValidateOutbound(); err != nil {
		return err
	}
	if c.SeqTopic == "" {
		c.SeqTopic = "kafka-seq"
	}
	if c.ConsumerGroup == "" {
		c.ConsumerGroup = "linkx-pusher"
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}

	// 老配置里的 log_level 继续生效:obs 没显式配置时沿用。
	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	c.Obs.SetDefaults("linkx-pusher")
	if c.LookupBatch <= 0 {
		c.LookupBatch = 500
	}
	if c.LookupConcurrency <= 0 {
		c.LookupConcurrency = 4
	}
	if c.PushTimeout <= 0 {
		c.PushTimeout = appconfig.Duration(3 * time.Second)
	}
	if c.RouteTimeout <= 0 {
		c.RouteTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.RetryBudget <= 0 {
		c.RetryBudget = appconfig.Duration(2 * time.Minute)
	}
	if c.PushBudget <= 0 {
		c.PushBudget = appconfig.Duration(30 * time.Second)
	}
	if c.MaxPollRecords <= 0 {
		c.MaxPollRecords = 500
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
	if c.Redis.Addr == "" {
		// 没有在线状态就不知道该推给谁,起服务没有意义。网关那边 Redis
		// 可以缺省(只发不收),pusher 不行。
		return errors.New("redis.addr 不能为空")
	}
	return nil
}
