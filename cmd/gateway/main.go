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
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/redis/rueidis"

	"github.com/plsenp/linkx/gateway"
	"github.com/plsenp/linkx/ingressclient"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/presence"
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
	mc, err := ingressclient.Dial(cfg.CoreAddr)
	if err != nil {
		return err
	}
	defer mc.Close()

	// Serve 用可取消的根 ctx;信号不直接取消它,否则引擎会硬停、跳过优雅排空。
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pres, err := setupPresence(rootCtx, &cfg, log)
	if err != nil {
		return err
	}

	srv, err := gateway.New(rootCtx, gateway.Config{
		Listen:         cfg.Listen,
		Auth:           gateway.StaticTokens(cfg.Tokens),
		Sender:         mc,
		Presence:       pres,
		SendTimeout:    cfg.SendTimeout.Std(),
		AuthTimeout:    cfg.AuthTimeout.Std(),
		MaxUnauth:      cfg.MaxUnauth,
		MaxUnauthPerIP: cfg.MaxUnauthPerIP,
		Logger:         log,
	})
	if err != nil {
		return err
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(rootCtx) }()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("gateway started", "listen", cfg.Listen, "core", cfg.CoreAddr,
		"presence", pres != nil, "gateway_addr", cfg.GatewayAddr)

	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	case <-sigCtx.Done():
		log.Info("signal received, draining")
	}

	shutdownCtx, scancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout.Std())
	defer scancel()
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
	// GatewayAddr 是本实例对外可达的地址,写进 Redis 供推送方转发。
	// 必须是别的进程能连上的地址 —— 填 127.0.0.1 会让所有推送打回自己。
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
	AuthTimeout     appconfig.Duration `json:"auth_timeout"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
	MaxUnauth       int                `json:"max_unauth"`
	MaxUnauthPerIP  int                `json:"max_unauth_per_ip"`
	LogLevel        string             `json:"log_level"`
}

func (c *config) setDefaults() error {
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = appconfig.Duration(5 * time.Second)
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
