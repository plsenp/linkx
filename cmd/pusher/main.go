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
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/redis/rueidis"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/clients/pushclient"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/presence"
	"github.com/plsenp/linkx/internal/pusher"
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

	rt, err := obs.Setup(rootCtx, cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()
	rt.RunHTTP()
	log := rt.Log()

	// ---- PG:群成员 ----
	pool, err := pgxpool.New(rootCtx, cfg.PGDSN)
	if err != nil {
		return fmt.Errorf("pg: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(rootCtx); err != nil {
		return fmt.Errorf("pg ping: %w", err)
	}

	// ---- Redis:谁在线、在哪个网关 ----
	//
	// pusher 只用 HVALS。不做 HEXPIRE 探针:那是写端(网关)才需要的
	// 能力校验,而这里连 HGETALL 都不写。Redis 版本不够也照样能读。
	rdb, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{cfg.Redis.Addr},
		Username:    cfg.Redis.Username,
		Password:    cfg.Redis.Password,
		SelectDB:    cfg.Redis.DB,
	})
	if err != nil {
		return fmt.Errorf("presence: 连接 redis %s 失败: %w", cfg.Redis.Addr, err)
	}
	defer rdb.Close()

	reader, err := presence.NewReader(rdb, cfg.Redis.KeyPrefix)
	if err != nil {
		return err
	}

	// ---- 网关连接池 ----
	pc := pushclient.New(log, append(cfg.Auth.DialOptions(), rt.DialOptions()...)...)
	defer pc.Close()

	fan, err := pusher.NewFanout(conv.NewMemberSource(conv.NewStore(pool), cfg.MemberCache.toConv(), log), reader, pc, pusher.Config{
		LookupBatch:       cfg.LookupBatch,
		LookupConcurrency: cfg.LookupConcurrency,
		PushTimeout:       cfg.PushTimeout.Std(),
		RouteTimeout:      cfg.RouteTimeout.Std(),
		RetryBudget:       cfg.RetryBudget.Std(),
		Logger:            log,
	})
	if err != nil {
		return err
	}

	// 业务计数:fanout 已有 Stats(),采样时读原子计数即可。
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

	// ---- NATS:已读回执事件 ----
	//
	// 回执与消息走两条入路(kafka-seq / NATS)、一条出路(fanout)。
	// NATS 连接不可用时起进程直接失败:回执是尽力而为,但「连不上还假装
	// 在推」会让缺口无声存在。
	nc, err := nats.Connect(cfg.NATSURL,
		nats.Name("linkx-pusher"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	defer nc.Close()
	// subject 不开放配置:发布端固定用 deliver.ReceiptSubject,订阅端若
	// 能单独改,改错就是回执静默全丢(NATS 不报错)。内部总线的 subject
	// 属于编译期契约,不属于运维参数。
	hub, err := pusher.NewReceiptHub(pusher.ReceiptHubConfig{
		Conn: nc, Fan: fan, Logger: log,
	})
	if err != nil {
		return err
	}
	defer func() { _ = hub.Close() }()

	cons, err := pusher.NewConsumer(pusher.ConsumerConfig{
		Brokers: cfg.KafkaBrokers,
		Topic:   cfg.SeqTopic,
		Group:   cfg.ConsumerGroup,
		Fanout:  fan,
		Logger:  log,
	})
	if err != nil {
		return err
	}
	defer cons.Close()

	errCh := make(chan error, 1)
	go func() { errCh <- cons.Run(rootCtx) }()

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

	s := fan.Stats()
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
	// RetryBudget 是一批记录放弃前允许重试多久。必须小于 kafka 的
	// max.poll.interval.ms(默认 5m),否则退避期间会被踢出消费组。
	RetryBudget     appconfig.Duration `json:"retry_budget"`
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
