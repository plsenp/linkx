// Command gateway 是长连接接入进程的入口。
//
// 它只做装配与生命周期:读配置、连消息服务、建 gateway.Server、等信号、优雅关停。
// 不连 Kafka、不连 NATS —— 那些都在 core 进程里。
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

	"github.com/redis/rueidis"
	"google.golang.org/grpc"

	"github.com/plsenp/linkx/gateway"
	"github.com/plsenp/linkx/historyclient"
	"github.com/plsenp/linkx/ingressclient"
	"github.com/plsenp/linkx/internal/caller"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/presence"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	"github.com/plsenp/linkx/readclient"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "gateway.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("gateway stopped", "err", err)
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

	// 到消息服务的 gRPC 连接。它是长连接复用的,不是每客户端一条。
	//
	// IngressService 与 HistoryService 都在 core 上,共用这一条连接 ——
	// 两条独立的连接只会让 keepalive、重连状态、连接数各维护一份。
	mc, err := ingressclient.Dial(cfg.CoreAddr, cfg.Auth.DialOptions()...)
	if err != nil {
		return err
	}
	defer mc.Close()
	hc := historyclient.NewFromConn(mc.Conn())
	rc := readclient.NewFromConn(mc.Conn())

	// Serve 用可取消的根 ctx;信号不直接取消它,否则引擎会硬停、跳过优雅排空。
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pres, err := setupPresence(rootCtx, &cfg, log)
	if err != nil {
		return err
	}

	srv, err := gateway.New(rootCtx, gateway.Config{
		Listen: cfg.Listen,
		Auth:   gateway.StaticTokens(cfg.Tokens),
		Sender: mc,
		// 撤回与发送是同一条下游连接:两者都要 IngressService,分两条
		// 只会多维护一份重连状态。
		Revoker:        mc,
		Presence:       pres,
		History:        hc,
		Exports:        hc,
		Reads:          rc,
		SendTimeout:    cfg.SendTimeout.Std(),
		HistoryTimeout: cfg.HistoryTimeout.Std(),
		AuthTimeout:    cfg.AuthTimeout.Std(),
		MaxUnauth:      cfg.MaxUnauth,
		MaxUnauthPerIP: cfg.MaxUnauthPerIP,
		Logger:         log,
	})
	if err != nil {
		return err
	}

	errCh := make(chan error, 2)
	go func() { errCh <- srv.Serve(rootCtx) }()

	// ---- gRPC:对 pusher 暴露 GatewayPushService ----
	//
	// 它与长连接是两个独立端口:长连接端口要过 L4 负载均衡、扛几十万并发连接,
	// 推送端口只服务集群内的 pusher。混在一个端口上的话,推送量就被迫跟连接数
	// 共享同一套限流与超时策略。
	glis, err := net.Listen("tcp", cfg.GRPCListen)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.GRPCListen, err)
	}
	gs := grpc.NewServer(cfg.Auth.ServerOptions()...)
	gatewayv1.RegisterGatewayPushServiceServer(gs, srv.PushService())
	go func() {
		// GracefulStop / Stop 之后 Serve 返回 ErrServerStopped,那不是故障。
		// 不在这里过滤的话,下面的 select 会把它当成「子系统挂了」先接走,
		// 而真正在排空的长连接结果就没人等了。
		if err := gs.Serve(glis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			errCh <- fmt.Errorf("grpc: %w", err)
		}
	}()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("gateway started", "listen", cfg.Listen, "grpc", cfg.GRPCListen,
		"core", cfg.CoreAddr, "presence", pres != nil, "gateway_addr", cfg.GatewayAddr)

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	// 关停顺序:先停止接推送,再排空长连接。
	//
	// 反过来的话,连接正在逐个消失而推送还在进来,每次 Push 都会把这些 uid
	// 记成 offline —— 关停期间的监控数据会凭空多出一批「presence 脏了」。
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

	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Warn("graceful shutdown incomplete, forcing close", "err", err)
	}
	cancel()
	if err := <-errCh; err != nil {
		return fmt.Errorf("serve: %w", err)
	}
	authed, sent, failed := srv.Stats()
	log.Info("gateway stopped", "authed", authed, "sent", sent, "failed", failed)
	return nil
}

// setupPresence 按配置建立在线状态注册表。返回 nil 表示不启用。
//
// 两类错误分开处理,因为处置方式相反:
//
//   - Redis 版本不支持 hash field 级 TTL → 直接失败。重试不会变好,而静默
//     降级会留下一个「看起来在跑、推送永远找不到人」的网关,比不启动更难查。
//   - 启动时连不上 Redis → 只记日志。每次操作都会重试,Redis 恢复后自动
//     接管;这里退出的话,Redis 的一次重启会让所有网关节点起不来。
//
// 这个区分与 Handler 的容错口径一致:在线状态是推送路由的索引,不是访问控制。
func setupPresence(ctx context.Context, cfg *config, log *slog.Logger) (gateway.Presence, error) {
	if cfg.Redis.Addr == "" {
		log.Warn("redis 未配置:本实例不参与在线状态,推送方找不到它的连接")
		return nil, nil
	}
	if cfg.GatewayAddr == "" {
		return nil, errors.New("gateway_addr 不能为空:推送方要靠它把消息转发到本实例")
	}

	// rueidis 在 NewClient 时就会拨号(它要先问出拓扑才能决定用单机还是集群
	// 客户端),所以连不上会直接返回错误 —— 这里的失败处理见下面。
	rdb, err := rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{cfg.Redis.Addr},
		Username:    cfg.Redis.Username,
		Password:    cfg.Redis.Password,
		SelectDB:    cfg.Redis.DB,
	})
	if err != nil {
		return nil, fmt.Errorf("presence: 连接 redis %s 失败: %w", cfg.Redis.Addr, err)
	}
	reg, err := presence.New(presence.Config{
		Client:    rdb,
		Gateway:   cfg.GatewayAddr,
		TTL:       cfg.PresenceTTL.Std(),
		Refresh:   cfg.PresenceRefresh.Std(),
		KeyPrefix: cfg.Redis.KeyPrefix,
		Logger:    log,
	})
	if err != nil {
		rdb.Close()
		return nil, err
	}

	if err := reg.Check(ctx); err != nil {
		if errors.Is(err, presence.ErrFieldTTLUnsupported) {
			rdb.Close()
			return nil, err
		}
		log.Warn("presence: redis 启动时不可用,后续操作会自动重试", "err", err)
	}

	// Run 只返回 nil(ctx 取消即退出)。连接在它退出后关闭,保证关停期间
	// 的 Unregister 还能用 —— 那是最需要删干净的时刻。
	go func() {
		_ = reg.Run(ctx)
		rdb.Close()
	}()
	return reg, nil
}

// ---- 配置 ----

type config struct {
	Listen string `json:"listen"`
	// GRPCListen 是 GatewayPushService 的监听地址。它和 Listen 是两个端口:
	// 长连接端口对外、要扛并发连接,推送端口只服务集群内的 pusher。
	GRPCListen string `json:"grpc_listen"`
	// GatewayAddr 是本实例对 pusher 可达的 gRPC 地址,写进 Redis 供推送方
	// 据此拨号。端口必须与 GRPCListen 一致,但不填 0.0.0.0/:9091 ——
	// pusher 拿到什么就拨什么,填了通配地址就全打回自己。
	GatewayAddr string `json:"gateway_addr"`
	// CoreAddr 是消息服务的 gRPC 地址。形态 A 指向 core 进程,形态 B 指向 ingress 服务。
	CoreAddr string           `json:"core_addr"`
	Tokens   map[string]int64 `json:"tokens"`

	// Redis 为空时不启用在线状态:网关仍然收发,只是推送方找不到它的连接。
	Redis struct {
		Addr string `json:"addr"`
		// Username 给 Redis 6 的 ACL 用;只有密码的部署留空即可。
		Username  string `json:"username"`
		Password  string `json:"password"`
		DB        int    `json:"db"`
		KeyPrefix string `json:"key_prefix"`
	} `json:"redis"`

	// PresenceTTL 是单条连接在 Redis 里的存活时间,默认 90s。
	// 它决定「网关被 kill -9 后,推送方还会往它上面打多久」。
	PresenceTTL appconfig.Duration `json:"presence_ttl"`
	// PresenceRefresh 是续期间隔,默认 TTL/3。
	PresenceRefresh appconfig.Duration `json:"presence_refresh"`

	SendTimeout     appconfig.Duration `json:"send_timeout"`
	HistoryTimeout  appconfig.Duration `json:"history_timeout"`
	AuthTimeout     appconfig.Duration `json:"auth_timeout"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
	MaxUnauth       int                `json:"max_unauth"`
	MaxUnauthPerIP  int                `json:"max_unauth_per_ip"`
	LogLevel        string             `json:"log_level"`

	// Auth 两个方向都要:入站是 pusher 调 GatewayPushService,出站是网关
	// 自己调 IngressService / HistoryService。
	Auth caller.Settings `json:"auth"`
}

func (c *config) setDefaults() error {
	if err := c.Auth.ValidateInbound(); err != nil {
		return err
	}
	if err := c.Auth.ValidateOutbound(); err != nil {
		return err
	}
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.GRPCListen == "" {
		c.GRPCListen = ":9091"
	}
	// gateway_addr 要写进 Redis 让 pusher 拨号。漏了端口的值看起来完全正常
	// (10.0.0.5 像地址),但拨号必然失败,而且失败信息只出现在 pusher 那边。
	if c.GatewayAddr != "" {
		if _, _, err := net.SplitHostPort(c.GatewayAddr); err != nil {
			return fmt.Errorf("gateway_addr 必须带端口(如 10.0.0.5:9091): %w", err)
		}
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.HistoryTimeout <= 0 {
		c.HistoryTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.AuthTimeout <= 0 {
		c.AuthTimeout = appconfig.Duration(10 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	if c.CoreAddr == "" {
		return errors.New("core_addr 不能为空")
	}
	if len(c.Tokens) == 0 {
		// 空 token 表意味着没人能认证成功,起服务没有意义。
		return errors.New("tokens 不能为空")
	}
	return nil
}
