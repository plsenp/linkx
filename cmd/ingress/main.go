// Command ingress 是形态 B 里的入口服务进程,也是网关 core_addr 指向的地方。
// 它对网关暴露两个服务,对业务后端暴露第三个:
//
//	IngressService  校验 → 写 raw → 等 seq(消息入口)
//	HistoryService  拉历史(gateway 用同一条 gRPC 连接调 Send 与历史)
//	ConvService     会话状态管理接口(建群 / 踢人 / 禁言 / 转让)+ relay
//
// 为什么三个服务挤在一个进程里,而不是「各拆各的」:
//
//   - 校验读 conv 状态,ConvService 写 conv 状态。同一进程意味着管理操作
//     返回时,后续消息的校验一定读到新状态 —— read-your-writes 不依赖
//     外部传播。relay 也在:它把 outbox 事件投到 raw,与 IngressService
//     共享同一个 raw producer 和 NATS 连接,分开部署只会多付两份连接
//     与两条跨进程路径,换不来任何独立扩容(三个都围绕 conv 状态,压力
//     同源)。
//   - gateway 只有一个 core_addr,IngressService 和 HistoryService 共用
//     一条 gRPC 连接。这个地址必须同时提供两个服务,所以 History 在这。
//     它是无状态读,水平扩容与 ingress 实例数一致 —— 这正是形态 B 需要
//     的方向:入口压力涨了就加 ingress 实例,而不是加一组新进程。
//
// History 不在这里强依赖 store 消费者:它直接读 PG 的 conv_msg,
// 消费者停了表照样能查,只是看不到最新落库的几条。
//
// 关停顺序:先停 gRPC(不再接新消息、不再受理管理操作)→ 停 relay
// (不再扫 outbox)→ 关 ingress 的 raw producer 与 NATS。请求内的投递
// 都是同步的(ProduceSync),关掉时不存在「已受理但没发出去」的记录。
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
	"github.com/plsenp/linkx/admin"
	"google.golang.org/grpc"

	"github.com/plsenp/linkx/archive"
	"github.com/plsenp/linkx/conv"
	"github.com/plsenp/linkx/history"
	"github.com/plsenp/linkx/ingress"
	"github.com/plsenp/linkx/internal/caller"
	appconfig "github.com/plsenp/linkx/internal/config"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
	"github.com/plsenp/linkx/read"
	"github.com/plsenp/linkx/store"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "ingress.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("ingress stopped", "err", err)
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

	// ---- PG:conv 状态(校验 / 管理 / 历史)与消息(历史) ----
	pool, err := pgxpool.New(rootCtx, cfg.PGDSN)
	if err != nil {
		return fmt.Errorf("pg: %w", err)
	}
	defer pool.Close()
	if err := pool.Ping(rootCtx); err != nil {
		return fmt.Errorf("pg ping: %w", err)
	}

	// ---- ingress:写 raw + 等 seq。Kafka 与 NATS 连接在这里建立, ----
	// ---- IngressService、ConvService 的 relay 共用这一个实例。    ----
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

	// 校验读的状态与 ConvService 写的状态是同一个 Store —— 这不是巧合,
	// 是第 5 节「每份状态只有一个写入方」的落地方式。
	convStore := conv.NewStore(pool)
	// 消息表。历史查询与「撤回哪一条」的判定都读它,同一个池。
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
		// 所以它跟成员校验共用一个开关,不单独配。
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

	// ---- gRPC:对网关与业务后端的入口面 ----
	lis, err := net.Listen("tcp", cfg.GRPCListen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.GRPCListen, err)
	}
	gs := grpc.NewServer(cfg.Auth.ServerOptions()...)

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

	// ---- relay:把 outbox 事件投到 raw,先于 ConvService 构造 ----
	// ---- (管理接口在返回前要用它做同步投递)。                 ----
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

	// ---- 历史:直接读 conv_msg,与 store 消费者解耦 ----

	// 冷读。对象存储没配就不装配:List 的 older 恒为 NONE,导出 RPC
	// 返回 Unimplemented,客户端行为是「翻到热表头就停」。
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
	// MarkRead 落库后经 NATS 发一条回执事件(单聊),由 pusher 进程推给
	// 对方。回执的发布连接与 raw 回复的连接分开:前者是业务事件流,
	// 后者是请求应答通道,生命周期与重连策略没有理由绑在一起。
	rcNc, err := nats.Connect(cfg.NATSURL,
		nats.Name("linkx-ingress-receipts"),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
	)
	if err != nil {
		return fmt.Errorf("nats(receipts): %w", err)
	}
	defer rcNc.Close()
	readSvc, err := read.New(read.Config{
		Store:    read.NewStore(pool),
		Access:   convStore,
		Receipts: read.NewNATSPublisher(rcNc, "", log),
		Logger:   log,
	})
	if err != nil {
		return err
	}
	readv1.RegisterReadServiceServer(gs, readSvc)

	errCh := make(chan error, 3)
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
	go func() { errCh <- relay.Run(rootCtx) }()

	// 冷数据下载。端口与 gRPC 分开:导出对象是几 MB 的 gzip,长连接
	// 的帧上限是 64KB。
	var dlSrv *http.Server
	if download != nil && cfg.ColdHTTP.Addr != "" {
		dlSrv = &http.Server{
			Addr:              cfg.ColdHTTP.Addr,
			Handler:           download.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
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

	log.Info("ingress started",
		"grpc", cfg.GRPCListen, "raw", cfg.RawTopic,
		"validation", cfg.validationOn(), "cold", cfg.ObjectStore.Endpoint != "")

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
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	// 关停:gRPC 先停(不再接单)→ relay 停(不再扫 outbox)→ 关 producer。
	// relay 与 IngressService 共享 producer,关 producer 前必须等 relay 退出。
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

	cancel()
	// 等剩下的子系统退出。上面的 select 已经消费过一个就少等一个,
	// 不然正常信号关停会白等到超时。
	for i := 0; i < 2-drained; i++ {
		select {
		case err := <-errCh:
			if runErr == nil && err != nil && !errors.Is(err, context.Canceled) {
				runErr = fmt.Errorf("subsystem exited: %w", err)
			}
		case <-shutdownCtx.Done():
			log.Warn("shutdown budget exhausted")
			return runErr
		}
	}

	log.Info("ingress stopped")
	return runErr
}

// ---- 配置 ----

type config struct {
	GRPCListen string `json:"grpc_listen"`
	// 与 core 的 admin_listen/admin_token 同义,见那边注释。
	// 形态 B 的管理查询落在 ingress —— conv/history 都在这里。
	AdminListen string `json:"admin_listen"`
	AdminToken  string `json:"admin_token"`
	PGDSN       string `json:"pg_dsn"`
	NATSURL     string `json:"nats_url"`
	LogLevel    string `json:"log_level"`

	KafkaBrokers []string `json:"kafka_brokers"`
	RawTopic     string   `json:"raw_topic"`

	SendTimeout      appconfig.Duration `json:"send_timeout"`
	OutboxInterval   appconfig.Duration `json:"outbox_interval"`
	EventSyncTimeout appconfig.Duration `json:"event_sync_timeout"`
	ShutdownTimeout  appconfig.Duration `json:"shutdown_timeout"`

	// RevokeWindow 是「发出后多久内可以撤回」。默认 2 分钟。
	//
	// 它同时是一条架构边界:窗口远小于热表保留期(默认 90 天),意味着
	// 「撤回一条已归档的消息」不可能发生 —— 那种情况要决定已生成的导出
	// 对象要不要重做,是另一个量级的工程。调大它之前先想清楚这件事。
	RevokeWindow appconfig.Duration `json:"revoke_window"`

	// AdminRevokeWindow 是后台可撤回的时间范围,默认 90 天。
	//
	// 它必须是热表保留期的**下界**(不能比归档更久),否则「撤回一条已归档
	// 的消息」会变成一个未定义行为:热表查不到行,判定无从做起,而归档对象
	// 又不能原地改写。真要放开,先解决归档那一侧。
	AdminRevokeWindow appconfig.Duration `json:"admin_revoke_window"`

	Validation struct {
		// 指针区分「没配」和「配了 false」。忘配的部署应该落到
		// 「严格」这一侧,而不是静默放行。
		Enabled *bool `json:"enabled"`
	} `json:"validation"`

	// 冷读配置。endpoint 为空表示这个部署不开冷读。
	ObjectStore struct {
		Endpoint  string `json:"endpoint"`
		Bucket    string `json:"bucket"`
		AccessKey string `json:"access_key"`
		SecretKey string `json:"secret_key"`
		Region    string `json:"region"`
		Secure    bool   `json:"secure"`
		Prefix    string `json:"prefix"`
	} `json:"object_store"`

	ColdHTTP struct {
		Addr string `json:"addr"`
	} `json:"cold_http"`

	// Auth 是调用方鉴权:谁能连进来、能调哪些 RPC。默认开启,
	// 没配 callers 直接启动失败 —— 漏配的部署不该变成「内网通即有权」。
	Auth caller.Settings `json:"auth"`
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
	if c.SendTimeout <= 0 {
		c.SendTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.OutboxInterval <= 0 {
		c.OutboxInterval = appconfig.Duration(time.Second)
	}
	if c.EventSyncTimeout <= 0 {
		c.EventSyncTimeout = appconfig.Duration(2 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.RevokeWindow <= 0 {
		c.RevokeWindow = appconfig.Duration(2 * time.Minute)
	}
	if c.AdminRevokeWindow <= 0 {
		c.AdminRevokeWindow = appconfig.Duration(90 * 24 * time.Hour)
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if err := c.Auth.ValidateInbound(); err != nil {
		return err
	}
	if c.PGDSN == "" {
		return errors.New("pg_dsn 不能为空")
	}
	if len(c.KafkaBrokers) == 0 {
		return errors.New("kafka_brokers 不能为空")
	}
	return nil
}

func (c *config) validationOn() bool {
	return c.Validation.Enabled == nil || *c.Validation.Enabled
}
