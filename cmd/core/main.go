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
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/redis/rueidis"
	"google.golang.org/grpc"

	"github.com/plsenp/linkx/admin"
	"github.com/plsenp/linkx/archive"
	"github.com/plsenp/linkx/conv"
	"github.com/plsenp/linkx/history"
	"github.com/plsenp/linkx/ingress"
	"github.com/plsenp/linkx/internal/caller"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/presence"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
	"github.com/plsenp/linkx/pushclient"
	"github.com/plsenp/linkx/pusher"
	"github.com/plsenp/linkx/read"
	seq "github.com/plsenp/linkx/sequencer"
	"github.com/plsenp/linkx/sequencer/adapter/kafkarun"
	"github.com/plsenp/linkx/sequencer/adapter/natsreply"
	"github.com/plsenp/linkx/sequencer/adapter/pgstore"
	"github.com/plsenp/linkx/store"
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
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: appconfig.ParseLevel(cfg.LogLevel)}))
	slog.SetDefault(log)

	// 根 ctx 只由关停流程取消;信号不直接取消它,否则引擎会硬停。
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// ---- PG:sequencer 的检查点与去重段 ----
	pool, err := pgxpool.New(rootCtx, cfg.PGDSN)
	if err != nil {
		return fmt.Errorf("pg: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(rootCtx); err != nil {
		return fmt.Errorf("pg ping: %w", err)
	}

	// ---- NATS:sequencer 回 seq 给 ingress ----
	nc, err := nats.Connect(cfg.NATSURL,
		nats.Name("linkx-core"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	defer nc.Close()

	// ---- ingress:写 raw + 等 seq ----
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

	// ---- sequencer:每个 raw 分区一个 worker ----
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

	// sequencer 放弃分区后内存状态已不可信,必须让整个进程退出。
	// 这里不 panic(那会跳过所有收尾),而是走正常关停再返回错误。
	fatalCh := make(chan error, 1)
	runner.OnFatal = func(err error) {
		select {
		case fatalCh <- err:
		default:
		}
	}

	// 子系统:sequencer、gRPC、outbox relay,以及可选的 store / pusher 消费者。
	storeOn := cfg.storeOn()
	pusherOn := cfg.pusherOn()
	subsystems := 3
	if storeOn {
		subsystems++
	}
	if pusherOn {
		subsystems++
	}
	errCh := make(chan error, subsystems)
	go func() { errCh <- runner.Run(rootCtx) }()

	// ---- gRPC:对网关暴露 IngressService,对内部暴露 ConvService ----
	lis, err := net.Listen("tcp", cfg.GRPCListen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.GRPCListen, err)
	}
	gs := grpc.NewServer(cfg.Auth.ServerOptions()...)

	// 校验读的状态与 ConvService 写的状态是同一个 Store:
	// 分开实例化并不影响正确性(都落到同一个 PG),但会让「这里配了没」
	// 多一个需要核对的地方。
	convStore := conv.NewStore(pool)
	// 消息表:撤回的归属判定与历史查询读同一张表,同一个池。
	msgStore := store.New(pool)

	// 内容校验始终开着:它不查库、不看会话状态,只判「正文本身合不合规」,
	// 没有「联调时想关掉」的理由。而空消息一旦入库,下游每一处都得处理它。
	//
	// 成员与封禁校验跟着 validation 开关走 —— 那个开关的语义是「信任调用方」,
	// 只在本地联调时用。
	validator := ingress.Validator(ingress.Chain{&ingress.ContentRules{}})
	var revokePolicy ingress.RevokePolicy
	if cfg.validationOn() {
		validator = ingress.Chain{
			ingress.NewRules(ingress.RulesConfig{Status: convStore}),
			&ingress.ContentRules{},
		}
		// 撤回的归属与窗口校验。关掉它等于「谁都能撤回任何人的消息」,
		// 所以跟成员校验共用一个开关。
		revokePolicy = ingress.NewRevokeRules(ingress.RevokeRulesConfig{
			Targets: msgStore,
			Window:  cfg.RevokeWindow.Std(),
		})
	} else {
		// 关掉校验等于「任何持有有效 token 的用户都能往任意会话发消息」。
		// 只在本地联调时关,不留成生产的默认值。
		log.Warn("成员校验已关闭:所有消息跳过成员与封禁检查(内容校验仍生效)")
		log.Warn("撤回校验已关闭:任何人都能撤回任何人的消息(仅本地联调)")
	}
	// 后台撤回的判定。它不跟 validation 开关走:那个开关的语义是
	// 「信任调用方」,而后台撤回本来就只有被令牌认证为管理端的调用方
	// 才够得着 —— 两道门是独立的。
	adminRevoke := ingress.AdminRevokePolicy(ingress.NewAdminRevokeRules(ingress.AdminRevokeRulesConfig{
		Targets: msgStore,
		Window:  cfg.AdminRevokeWindow.Std(),
	}))

	ingressv1.RegisterIngressServiceServer(gs, ingress.NewService(ingress.ServiceConfig{
		Deliverer:         ing,
		Validator:         validator,
		RevokePolicy:      revokePolicy,
		AdminRevokePolicy: adminRevoke,
		SendTimeout:       cfg.SendTimeout.Std(),
		Logger:            log,
	}))
	// ---- outbox relay:把状态变更事件投到 raw ----
	//
	// 先于 ConvService 构造:管理接口在返回前要用它把事件同步推进 raw,
	// 否则「加人」的响应会先于「X 加入群聊」出现在时间线上 ——
	// 状态是同步的,通知却是异步的,两者在时间线里就错位了。
	//
	// 定时扫描仍然保留:同步投递失败(或进程就在这一步崩了)时由它兜底。
	relay := conv.NewRelay(conv.RelayConfig{
		Store:    convStore,
		Deliver:  ing,
		Interval: cfg.OutboxInterval.Std(),
		Logger:   log,
	})

	convv1.RegisterConvServiceServer(gs, conv.NewService(conv.ServiceConfig{
		Store:       convStore,
		Pusher:      relay,
		SyncTimeout: cfg.EventSyncTimeout.Std(),
		Logger:      log,
	}))

	// ---- 历史查询 ----
	//
	// 与 store 消费者解耦:消费者可能被关掉(形态 B 里 store 独立部署),
	// 而历史查询读的是同一张表,不依赖那个消费者在不在跑。

	// 冷读:对象存储没配就不装配,List 的 older 恒为 NONE,导出 RPC
	// 返回 Unimplemented。让「没有冷数据」和「读不了冷数据」在这里
	// 变成同一件事 —— 两者的客户端行为都是「翻到热表头为止」。
	var (
		coldIndex  history.Cold
		coldExport history.Exports
		download   *history.Download
	)
	if cfg.ObjectStore.Endpoint != "" {
		blob, err := archive.NewS3(rootCtx, archive.S3Config{
			Endpoint:  cfg.ObjectStore.Endpoint,
			Bucket:    cfg.ObjectStore.Bucket,
			AccessKey: cfg.ObjectStore.AccessKey,
			SecretKey: cfg.ObjectStore.SecretKey,
			Region:    cfg.ObjectStore.Region,
			Secure:    cfg.ObjectStore.Secure,
			Prefix:    cfg.ObjectStore.Prefix,
		})
		if err != nil {
			return err
		}
		tasks := archive.NewTasks(pool, archive.TasksConfig{})
		coldIndex = archive.NewIndex(pool)
		coldExport = tasks
		download, err = history.NewDownload(history.DownloadConfig{
			Tasks: tasks, Blob: blob, Access: convStore, Logger: log,
		})
		if err != nil {
			return err
		}
	} else {
		log.Warn("object_store 未配置:历史查询只覆盖热窗口,更早的部分不可读")
	}

	histSvc, err := history.New(history.Config{
		Loader:  msgStore,
		Access:  convStore,
		Exports: coldExport,
		Cold:    coldIndex,
		Logger:  log,
	})
	if err != nil {
		return err
	}
	historyv1.RegisterHistoryServiceServer(gs, histSvc)

	// 已读位置。它和 history 在同一个进程上,但走自己的表与自己的服务:
	// 已读每天改几十次,历史只增不改,两者的存储与生命周期完全不同。
	//
	// MarkRead 落库后经 NATS 发一条回执事件(单聊),由 pusher 推给对方;
	// hub 在本进程起 —— 形态 A 的 fanout 也在这里,回执的推送路径与消息
	// 的完全一致。
	readSvc, err := read.New(read.Config{
		Store:    read.NewStore(pool),
		Access:   convStore,
		Receipts: read.NewNATSPublisher(nc, "", log),
		Logger:   log,
	})
	if err != nil {
		return err
	}
	readv1.RegisterReadServiceServer(gs, readSvc)
	go func() { errCh <- gs.Serve(lis) }()

	// ---- 管理查询:独立端口,显式配置才启动 ----
	var adminGS *grpc.Server
	if cfg.AdminListen != "" {
		adminLis, err := net.Listen("tcp", cfg.AdminListen)
		if err != nil {
			return fmt.Errorf("listen admin %s: %w", cfg.AdminListen, err)
		}
		adminGS = admin.NewServer(pool, cfg.AdminToken, log)
		go func() { errCh <- adminGS.Serve(adminLis) }()
		log.Info("admin service listening", "addr", cfg.AdminListen,
			"token", map[bool]string{true: "set", false: "EMPTY (all requests refused)"}[cfg.AdminToken != ""])
	}

	// ---- 冷数据下载 ----
	//
	// 独立端口而不是挂在 gRPC 上:导出对象是几 MB 的 gzip,长连接的帧
	// 上限是 64KB。这里也不复用 gateway 的 HTTP 入口 —— 它是另一条
	// 生命周期的进程,下载端点必须跟着 HistoryService 走。
	var dlSrv *http.Server
	if download != nil && cfg.ColdHTTP.Addr != "" {
		dlSrv = &http.Server{
			Addr:              cfg.ColdHTTP.Addr,
			Handler:           download.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			// 写超时不设:导出对象可能有几 MB,慢网络下固定超时会截断
			// 传输。真正的上限由请求的 context(30s)控制。
		}
		go func() {
			log.Info("cold download listening", "addr", cfg.ColdHTTP.Addr)
			if err := dlSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
		defer func() {
			sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer scancel()
			_ = dlSrv.Shutdown(sctx)
		}()
	}

	go func() { errCh <- relay.Run(rootCtx) }()

	// ---- store:消费 kafka-seq 落库 ----
	//
	// 形态 A 里它和 sequencer 同进程,但消费组必须不同 —— 共用会让两个
	// 消费者互相抢分区,各拿一半,两边都缺数据。
	if storeOn {
		cons, err := store.NewConsumer(store.ConsumerConfig{
			Brokers: cfg.KafkaBrokers,
			Topic:   cfg.SeqTopic,
			Group:   cfg.storeGroup(),
			Logger:  log,
		}, msgStore)
		if err != nil {
			return err
		}
		defer cons.Close()
		go func() { errCh <- cons.Run(rootCtx) }()
	} else {
		log.Warn("store 已关闭:kafka-seq 不会有消费者,消息历史不会落库")
	}

	// ---- pusher:消费 kafka-seq 推给在线用户 ----
	//
	// 消费组必须与 sequencer、store 都不同(见 7.2)。它只读在线状态
	// (HVALS),不做 HEXPIRE 探针:那是写端(网关)的能力校验,读端连
	// HGETALL 都不写,Redis 版本不够也照样能读。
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
		pc := pushclient.New(log, cfg.Auth.DialOptions()...)
		defer pc.Close()

		// 收件人来自 convStore:校验读的状态、ConvService 写的状态、
		// 推送算收件人用的状态,是同一份。
		fan, err = pusher.NewFanout(conv.NewMemberSource(convStore, conv.CacheConfig{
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
			Brokers: cfg.KafkaBrokers,
			Topic:   cfg.SeqTopic,
			Group:   cfg.pusherGroup(),
			Fanout:  fan,
			Logger:  log,
		})
		if err != nil {
			return err
		}
		defer pcons.Close()
		go func() { errCh <- pcons.Run(rootCtx) }()
	}

	log.Info("core started",
		"grpc", cfg.GRPCListen, "raw_topic", cfg.RawTopic, "seq_topic", cfg.SeqTopic,
		"validation", cfg.validationOn(), "store", storeOn, "pusher", pusherOn,
		"redis", cfg.Redis.Addr, "cold", cfg.ObjectStore.Endpoint != "")

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var runErr error
	drained := 0
	select {
	case err := <-errCh:
		drained = 1
		if err != nil && !errors.Is(err, context.Canceled) {
			runErr = fmt.Errorf("subsystem exited: %w", err)
		}
	case err := <-fatalCh:
		runErr = fmt.Errorf("sequencer abandoned a partition: %w", err)
		log.Error("fatal sequencer error, shutting down", "err", err)
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	// 关停顺序:先停止接单,再停在途投递,最后停 sequencer。
	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()

	stopped := make(chan struct{})
	go func() {
		gs.GracefulStop()
		if adminGS != nil {
			adminGS.GracefulStop()
		}
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-shutdownCtx.Done():
		log.Warn("grpc graceful stop timed out, forcing")
		gs.Stop()
	}

	runner.Close()
	cancel()
	// 等两个子系统确实退出,避免日志先于它们打印。
	// 如果上面的 select 已经消费过一个子系统的退出事件,这里只等剩下的。
	for i := 0; i < subsystems-drained; i++ {
		select {
		case err := <-errCh:
			if runErr == nil && err != nil && !errors.Is(err, context.Canceled) {
				runErr = fmt.Errorf("subsystem exited: %w", err)
			}
		case <-shutdownCtx.Done():
			return runErr
		}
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

type config struct {
	GRPCListen string `json:"grpc_listen"`
	// AdminListen 是管理查询服务的监听地址(AdminService,给管理后台
	// 用,避免直连 PG)。空 = 不启动。独立端口是有意的网络边界:
	// 部署上应只绑内网/本机,与可能暴露公网的用户 RPC 分开。
	AdminListen string `json:"admin_listen"`
	// AdminToken 是管理查询的静态密钥(gRPC metadata x-admin-token)。
	// 管理员不是用户体系的一员,不走 authclient;留空时 admin server
	// 即使启动也拒绝所有请求(fail-closed)。
	AdminToken string `json:"admin_token"`
	PGDSN      string `json:"pg_dsn"`
	NATSURL    string `json:"nats_url"`
	LogLevel   string `json:"log_level"`

	KafkaBrokers  []string `json:"kafka_brokers"`
	RawTopic      string   `json:"raw_topic"`
	SeqTopic      string   `json:"seq_topic"`
	ConsumerGroup string   `json:"consumer_group"`
	InstanceID    string   `json:"instance_id"`
	// PartitionCount 是 raw/kafka-seq 的分区数,必须与 topic 实际分区数、
	// migrations/0002_seed_partitions.sql 的 seed 行数一致。启动时校验。
	PartitionCount int `json:"partition_count"`

	SendTimeout     appconfig.Duration `json:"send_timeout"`
	OutboxInterval  appconfig.Duration `json:"outbox_interval"`
	SessionTimeout  appconfig.Duration `json:"session_timeout"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`

	// EventSyncTimeout 是管理接口同步投递事件的上限。它决定了「Kafka 抖动时
	// 加人/退群最多慢多久」,不是事件一定要在这段时间内投出去 —— 投不出去
	// 就留给 relay,状态已经提交,回滚不了。
	EventSyncTimeout appconfig.Duration `json:"event_sync_timeout"`

	// RevokeWindow 是「发出后多久内可以撤回」。默认 2 分钟。
	// 它同时是架构边界:窗口远小于热表保留期,「撤回一条已归档的消息」
	// 才不可能发生。调大它之前先想清楚导出对象要不要重做。
	RevokeWindow appconfig.Duration `json:"revoke_window"`

	// AdminRevokeWindow 是后台可撤回的时间范围,默认 90 天。它必须是热表
	// 保留期的下界 —— 超过热窗口的消息归档了,热表查不到行,判定无从做起。
	AdminRevokeWindow appconfig.Duration `json:"admin_revoke_window"`

	// Redis 目前只有 pusher 用:读在线状态(HVALS)。网关是写端,两边
	// 必须指向同一个实例、同一个 db、同一个 key 前缀 —— 不然表现为
	// 「推送永远找不到人」,且没有任何报错。
	Redis struct {
		Addr     string `json:"addr"`
		Username string `json:"username"`
		Password string `json:"password"`
		DB       int    `json:"db"`
		// KeyPrefix 必须与网关一致,两边默认都是 "online:"。
		// 改一边就必须同时改另一边。
		KeyPrefix string `json:"key_prefix"`
	} `json:"redis"`

	Validation struct {
		// 用指针区分「没配」和「配了 false」。零值 false 会让忘记配的
		// 部署静默跳过校验,那是最危险的方向。
		Enabled *bool `json:"enabled"`
	} `json:"validation"`

	// Auth 是调用方鉴权:谁能连进来、能调哪些 RPC。默认开启,
	// 没配 callers 直接启动失败 —— 漏配的部署不该变成「内网通即有权」。
	Auth caller.Settings `json:"auth"`

	Store struct {
		// 同样默认开启:核心链路跑通比「省一个消费者」重要。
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
		// TTL 只是兜底(见 conv/membercache.go 的包注释)。
		MemberCache struct {
			Enabled    *bool              `json:"enabled"`
			TTL        appconfig.Duration `json:"ttl"`
			MaxEntries int                `json:"max_entries"`
			MaxUIDs    int                `json:"max_uids"`
		} `json:"member_cache"`
	} `json:"pusher"`

	// ObjectStore 是冷数据的归宿。endpoint 为空表示这个部署不开冷读 ——
	// 归档器会另外配置,这里只管「查询端能不能把冷数据取回来」。
	ObjectStore struct {
		Endpoint  string `json:"endpoint"`
		Bucket    string `json:"bucket"`
		AccessKey string `json:"access_key"`
		SecretKey string `json:"secret_key"`
		Region    string `json:"region"`
		Secure    bool   `json:"secure"`
		Prefix    string `json:"prefix"`
	} `json:"object_store"`

	// ColdHTTP 是冷数据下载端点。它与 gRPC 端口分开:导出对象是几 MB 的
	// gzip,长连接的帧上限是 64KB。
	ColdHTTP struct {
		Addr string `json:"addr"`
	} `json:"cold_http"`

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
	if c.GRPCListen == "" {
		c.GRPCListen = ":9090"
	}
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
	if c.SendTimeout <= 0 {
		c.SendTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.OutboxInterval <= 0 {
		c.OutboxInterval = appconfig.Duration(time.Second)
	}
	if c.EventSyncTimeout <= 0 {
		c.EventSyncTimeout = appconfig.Duration(2 * time.Second)
	}
	if c.RevokeWindow <= 0 {
		c.RevokeWindow = appconfig.Duration(2 * time.Minute)
	}
	if c.AdminRevokeWindow <= 0 {
		c.AdminRevokeWindow = appconfig.Duration(90 * 24 * time.Hour)
	}
	if c.SessionTimeout <= 0 {
		c.SessionTimeout = appconfig.Duration(10 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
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
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if err := c.Auth.ValidateInbound(); err != nil {
		return err
	}
	// 内嵌 pusher 要调网关的推送服务,所以也要出站凭据;
	// 关掉 pusher 的部署(形态 B 的 core)不该被迫配一个用不上的令牌。
	if c.pusherOn() {
		if err := c.Auth.ValidateOutbound(); err != nil {
			return err
		}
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
	// 默认开启的子系统,缺依赖就拒绝启动。宁可失败得早、失败得响:
	// 「推送不工作」的表象是用户收不到消息,等用户报障已经太晚。
	if c.pusherOn() && c.Redis.Addr == "" {
		return errors.New("redis.addr 不能为空:pusher 默认开启,需要读在线状态;" +
			"不推送的部署请显式置 pusher.enabled = false")
	}
	return nil
}

// validationOn 表示是否开启业务校验。默认开启:忘配的部署应该是「严格」
// 而不是「放行」。
func (c *config) validationOn() bool {
	return c.Validation.Enabled == nil || *c.Validation.Enabled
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
