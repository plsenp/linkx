// Command gateway 是长连接接入进程的入口。
//
// 它只做装配与生命周期:读配置、连消息服务、建 gateway.Server、等信号、优雅关停。
// 不连 Kafka、不连 NATS —— 那些都在 core 进程里。
package main

import (
	"context"
	"crypto/tls"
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

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/clients/authclient"
	"github.com/plsenp/linkx/internal/clients/convclient"
	"github.com/plsenp/linkx/internal/clients/historyclient"
	"github.com/plsenp/linkx/internal/clients/ingressclient"
	"github.com/plsenp/linkx/internal/clients/profileclient"
	"github.com/plsenp/linkx/internal/clients/readclient"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/gateway"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/presence"
	"github.com/plsenp/linkx/internal/wire"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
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
	// Serve 用可取消的根 ctx;信号不直接取消它,否则引擎会硬停、跳过优雅排空。
	rootCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	rt, log, err := app.InitObs(rootCtx, "linkx-gateway", cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()

	// 到消息服务的 gRPC 连接。它是长连接复用的,不是每客户端一条。
	//
	// IngressService 与 HistoryService 都在 core 上,共用这一条连接 ——
	// 两条独立的连接只会让 keepalive、重连状态、连接数各维护一份。
	mc, err := ingressclient.Dial(cfg.CoreAddr, append(cfg.Auth.DialOptions(), rt.DialOptions()...)...)
	if err != nil {
		return err
	}
	defer mc.Close()
	hc := historyclient.NewFromConn(mc.Conn())
	rc := readclient.NewFromConn(mc.Conn())
	cc := convclient.NewFromConn(mc.Conn())
	// 用户资料与 ConvService 同一个 core 进程,复用同一条连接。
	pc := profileclient.NewFromConn(mc.Conn())

	// 认证先装配:配错(两个都配/都不配/证书文件缺失)是部署时能立刻发现的
	// 错,没必要先花时间建 gRPC 连接和 Redis 探针,再在一个更远的报错里
	// 把它盖住。
	auth, closeAuth, err := setupAuth(&cfg, log, rt.Metrics(), rt.DialOptions())
	if err != nil {
		return err
	}
	defer closeAuth()

	tlsCfg, err := cfg.loadTLS()
	if err != nil {
		return err
	}
	if tlsCfg == nil {
		if cfg.Profile == "prod" {
			return errors.New("profile=prod 要求配置 tls.cert_file 与 tls.key_file:" +
				"公网 token 与消息不能明文过网(开发联调用 profile=dev 或不填)")
		}
		log.Warn("未启用 TLS:token 会明文过网,只允许用于开发联调(生产用 profile=prod 强制)")
	}

	pres, err := setupPresence(rootCtx, &cfg, log)
	if err != nil {
		return err
	}

	srv, err := gateway.New(rootCtx, gateway.Config{
		Listen: cfg.Listen,
		Auth:   auth,
		Sender: mc,
		// 撤回与发送是同一条下游连接:两者都要 IngressService,分两条
		// 只会多维护一份重连状态。
		Revoker:  mc,
		Presence: pres,
		History:  hc,
		Exports:  hc,
		Reads:    rc,
		// 会话管理与消息服务在同一个 core 进程(ConvService 注册在同一个
		// gRPC server),复用这条连接;convclient 是纯包装,不建新连接。
		Convs:           cc,
		Profiles:        pc,
		SendTimeout:     cfg.SendTimeout.Std(),
		HistoryTimeout:  cfg.HistoryTimeout.Std(),
		ConvTimeout:     cfg.ConvTimeout.Std(),
		AuthTimeout:     cfg.AuthTimeout.Std(),
		IdleTimeout:     cfg.IdleTimeout.Std(),
		MaxUnauth:       cfg.MaxUnauth,
		MaxUnauthPerIP:  cfg.MaxUnauthPerIP,
		MaxAuthed:       cfg.MaxAuthed,
		MaxAuthedPerUID: cfg.MaxAuthedPerUID,
		MaxAuthedPerIP:  cfg.MaxAuthedPerIP,
		Observer: wire.StageMetrics(rt.Metrics(), "gateway_stage_seconds",
			"网关上行帧处理耗时(send/revoke/total)。"),
		TLS:                 tlsCfg,
		TLSHandshakeTimeout: cfg.TLS.HandshakeTimeout.Std(),
		Logger:              log,
	})
	if err != nil {
		return err
	}

	// 业务计数:网关自己统计的认证/发送/失败,采样时读原子计数。
	mx := rt.Metrics()
	gst := func(f func() (int64, int64, int64), idx int) func() float64 {
		return func() float64 {
			authed, sent, failed := f()
			switch idx {
			case 0:
				return float64(authed)
			case 1:
				return float64(sent)
			default:
				return float64(failed)
			}
		}
	}
	mx.CounterFunc("gateway_authed_total", "认证通过的连接/请求数。", gst(srv.Stats, 0))
	mx.CounterFunc("gateway_sent_total", "成功下发的帧数。", gst(srv.Stats, 1))
	mx.CounterFunc("gateway_failed_total", "下发失败的帧数。", gst(srv.Stats, 2))
	// 已认证连接配额:gauge 看当前水位,rejected 看是否有人撞墙。
	mx.GaugeFunc("gateway_authed_connections", "当前已认证连接数。", func() float64 {
		n, _ := srv.ConnStats()
		return float64(n)
	})
	mx.CounterFunc("gateway_authed_rejected_total", "超过已认证连接配额被拒绝的连接数。", func() float64 {
		_, rejected := srv.ConnStats()
		return float64(rejected)
	})
	// 读空闲回收与下行慢消费者:两者如果只留在日志里,容量问题会表现为
	// 「用户说消息没收到」而监控看不出来。
	mx.CounterFunc("gateway_idle_closed_total", "因服务端读空闲超时被回收的连接数。", func() float64 {
		return float64(srv.IdleClosed())
	})
	mx.CounterFunc("gateway_push_slow_failed_total", "下行扇出失败的连接数累计(慢消费者/正在关闭)。", func() float64 {
		return float64(srv.SlowPushFailed())
	})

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
	gs := grpc.NewServer(append(append(rt.ServerOptions(), cfg.Auth.ServerOptions()...), app.ServerOptions()...)...)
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
	log.Info("gateway started", "listen", cfg.Listen, "tls", tlsCfg != nil, "grpc", cfg.GRPCListen,
		"core", cfg.CoreAddr, "presence", pres != nil, "gateway_addr", cfg.GatewayAddr)

	select {
	case err := <-errCh:
		// 子系统先退出:正常关停(ErrServerStopped/context.Canceled)不算故障,
		// 否则 SIGTERM 会被当成崩溃变成 exit 1。
		if err != nil && !app.IsShutdownErr(err) {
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
	if err := <-errCh; err != nil && !app.IsShutdownErr(err) {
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
		// 启动瞬间连不上不该拖垮整个网关:Redis 的一次重启会让所有网关节点
		// 起不来,而在线状态只是推送路由的索引,不是访问控制。降级为「本实例
		// 不参与在线状态」并明确告知需要重启恢复 —— NewClient 失败意味着没有
		// 可用的 client,运行期无法自动重连,这一点必须写进日志,不能沿用
		// 「后续操作会自动重试」的说法。
		//
		// 需要严格 fail-closed 的部署(例如在线状态是硬依赖)可以设
		// redis.require_on_start=true,让配置错误/依赖缺失在启动期暴露。
		if cfg.Redis.RequireOnStart {
			return nil, fmt.Errorf("presence: 连接 redis %s 失败(redis.require_on_start=true): %w", cfg.Redis.Addr, err)
		}
		log.Warn("presence: redis 启动时不可达,本实例暂不参与在线状态(需重启恢复);"+
			"设 redis.require_on_start=true 可改为拒绝启动", "addr", cfg.Redis.Addr, "err", err)
		return nil, nil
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
	// Profile 是部署环境:"dev"(默认)或 "prod"。
	//
	// 它只用于「安全默认值」的取舍,不改变任何业务逻辑:
	//   - prod 下缺 TLS 配置拒绝启动(token/消息不能明文过网);
	//   - dev 下缺 TLS 只告警,方便本机联调。
	// 非法值直接报错,不静默当 dev —— 拼错的 profile 等于静默降级。
	Profile string `json:"profile"`
	Listen  string `json:"listen"`
	// GRPCListen 是 GatewayPushService 的监听地址。它和 Listen 是两个端口:
	// 长连接端口对外、要扛并发连接,推送端口只服务集群内的 pusher。
	GRPCListen string `json:"grpc_listen"`
	// GatewayAddr 是本实例对 pusher 可达的 gRPC 地址,写进 Redis 供推送方
	// 据此拨号。端口必须与 GRPCListen 一致,但不填 0.0.0.0/:9091 ——
	// pusher 拿到什么就拨什么,填了通配地址就全打回自己。
	GatewayAddr string `json:"gateway_addr"`
	// CoreAddr 是消息服务的 gRPC 地址。形态 A 指向 core 进程,形态 B 指向 ingress 服务。
	CoreAddr string `json:"core_addr"`
	// Tokens 是开发联调用的静态 token 表。生产用 AuthService,两者互斥:
	// 同时配会让「这次认证到底走的哪条路」变成一个靠猜的问题。
	Tokens map[string]int64 `json:"tokens"`

	// AuthService 是独立认证服务。linkx 不签发、不续期、不吊销 token ——
	// 客户端先从认证服务取 token,再带 token 连网关,网关调它换 uid。
	AuthService struct {
		Addr string `json:"addr"`
		// Token 是网关对认证服务出示的调用方凭据(内网可选)。
		Token string `json:"token"`
		// Timeout 是单次 Verify 的上限,默认 500ms。
		Timeout appconfig.Duration `json:"timeout"`
		// CacheTTL 是缓存的新鲜期,默认 60s。**它同时是吊销的生效延迟上限**。
		CacheTTL appconfig.Duration `json:"cache_ttl"`
		// StaleTTL 是认证服务不可用时,过期缓存仍可兜底的时长,默认等于 CacheTTL。
		// 只在回源失败时生效;最坏吊销延迟 = cache_ttl + stale_ttl。
		StaleTTL appconfig.Duration `json:"stale_ttl"`
		// CacheSize 是 LRU 容量,默认 10 万。
		CacheSize int `json:"cache_size"`
		// MaxInflight 是同时压在上游的请求上限,默认 256。无效 token 的
		// 随机刷会全部穿透缓存,没有这个上限就是把认证服务交出去。
		MaxInflight int `json:"max_inflight"`
	} `json:"auth_service"`

	// Redis 为空时不启用在线状态:网关仍然收发,只是推送方找不到它的连接。
	Redis struct {
		Addr string `json:"addr"`
		// Username 给 Redis 6 的 ACL 用;只有密码的部署留空即可。
		Username  string `json:"username"`
		Password  string `json:"password"`
		DB        int    `json:"db"`
		KeyPrefix string `json:"key_prefix"`
		// RequireOnStart=true 时,启动瞬间连不上 Redis 会拒绝启动;默认 false
		// 表示降级为「本实例不参与在线状态」。在线状态是推送路由的索引、
		// 不是访问控制,默认不应该因为一次 Redis 重启把所有网关打挂。
		RequireOnStart bool `json:"require_on_start"`
	} `json:"redis"`

	// PresenceTTL 是单条连接在 Redis 里的存活时间,默认 90s。
	// 它决定「网关被 kill -9 后,推送方还会往它上面打多久」。
	PresenceTTL appconfig.Duration `json:"presence_ttl"`
	// PresenceRefresh 是续期间隔,默认 TTL/3。
	PresenceRefresh appconfig.Duration `json:"presence_refresh"`

	SendTimeout    appconfig.Duration `json:"send_timeout"`
	HistoryTimeout appconfig.Duration `json:"history_timeout"`
	// ConvTimeout 是单次会话管理操作(建群/加人/退群/解散)的上限,默认 5s。
	ConvTimeout appconfig.Duration `json:"conv_timeout"`
	AuthTimeout appconfig.Duration `json:"auth_timeout"`
	// IdleTimeout 是已认证连接的服务端读空闲超时,默认 120s。
	// 死连接回收的第三道(FIN/RST、TCP keepalive 之外的可控一道)。
	IdleTimeout     appconfig.Duration `json:"idle_timeout"`
	ShutdownTimeout appconfig.Duration `json:"shutdown_timeout"`
	MaxUnauth       int                `json:"max_unauth"`
	MaxUnauthPerIP  int                `json:"max_unauth_per_ip"`
	// MaxAuthed / MaxAuthedPerUID / MaxAuthedPerIP 是已认证连接的配额。
	// 只配 MaxUnauth 不够:拿到有效 token 后循环换 device 就能无限建连。
	// 0 = 不限(per_uid 缺省 8);L4 代理是否保留源 IP 会改变 per_ip 的实际含义。
	MaxAuthed       int    `json:"max_authed"`
	MaxAuthedPerUID int    `json:"max_authed_per_uid"`
	MaxAuthedPerIP  int    `json:"max_authed_per_ip"`
	LogLevel        string `json:"log_level"`

	// Auth 两个方向都要:入站是 pusher 调 GatewayPushService,出站是网关
	// 自己调 IngressService / HistoryService。
	Auth caller.Settings `json:"auth"`

	// TLS 配了 cert_file + key_file 就启用,整条长连接端口强制 TLS。
	//
	// 刻意不给 enabled 开关:两个路径只填一个必然是配置错误,让它在启动时报
	// 比在握手时静默退回明文安全得多。不启用就整段留空。
	TLS struct {
		CertFile string `json:"cert_file"`
		KeyFile  string `json:"key_file"`
		// MinVersion 取 "1.2"(默认)或 "1.3"。1.2 是底线:TLS 1.0/1.1
		// 已被主流浏览器与移动平台废弃,而 Go 的默认值也是 1.2。
		MinVersion string `json:"min_version"`
		// HandshakeTimeout 是单连接握手上限,默认 10s。
		HandshakeTimeout appconfig.Duration `json:"handshake_timeout"`
	} `json:"tls"`

	// Obs 是可观测性配置(日志/指标/trace)。
	Obs obs.Settings `json:"obs"`
}

func (c *config) setDefaults() error {
	if c.Profile == "" {
		c.Profile = "dev"
	}
	if c.Profile != "dev" && c.Profile != "prod" {
		return fmt.Errorf("profile 只能是 dev 或 prod,当前 %q", c.Profile)
	}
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
		host, port, err := net.SplitHostPort(c.GatewayAddr)
		if err != nil {
			return fmt.Errorf("gateway_addr 必须带端口(如 10.0.0.5:9091): %w", err)
		}
		_ = host
		// 端口必须与 grpc_listen 一致:pusher 拿 gateway_addr 拨的是
		// GatewayPushService 的监听端口。不一致时启动完全正常,所有推送
		// 却都拨不通 —— 这是最难排查的配置分叉之一。
		if c.GRPCListen != "" {
			_, grpcPort, err := net.SplitHostPort(c.GRPCListen)
			if err == nil && port != grpcPort {
				return fmt.Errorf(
					"gateway_addr 端口(%s)与 grpc_listen 端口(%s)不一致:pusher 会拨到一个没人监听的端口",
					port, grpcPort)
			}
		}
	}
	if c.SendTimeout <= 0 {
		// 逐跳超时预算:内层 ingress.Service 的 Send 预算是 5s(produce + 等
		// seq 回复),网关这一层必须比它长,否则内层还没超时外层就先放弃了
		// —— 客户端拿到 TIMEOUT 断连,而消息其实可能已经写入。
		c.SendTimeout = appconfig.Duration(6 * time.Second)
	}
	if c.HistoryTimeout <= 0 {
		c.HistoryTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.ConvTimeout <= 0 {
		c.ConvTimeout = appconfig.Duration(5 * time.Second)
	}
	if c.AuthTimeout <= 0 {
		c.AuthTimeout = appconfig.Duration(10 * time.Second)
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = appconfig.Duration(120 * time.Second)
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	// 老配置里的 log_level 继续生效:obs 没显式配置时沿用。
	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	c.Obs.SetDefaults("linkx-gateway")
	if c.CoreAddr == "" {
		return errors.New("core_addr 不能为空")
	}
	// 认证只有两条路:调独立认证服务(生产),或用静态表(开发)。
	// 两个都配会让「这次认证走的哪条路」靠猜;两个都不配则没人能连上来。
	switch {
	case c.AuthService.Addr != "" && len(c.Tokens) > 0:
		return errors.New("auth_service.addr 与 tokens 不能同时配置")
	case c.AuthService.Addr == "" && len(c.Tokens) == 0:
		return errors.New("必须配置 auth_service.addr(生产)或 tokens(开发联调)")
	}
	return nil
}

// setupAuth 按配置建立认证能力。返回的 cleanup 在关停时调用。
func setupAuth(cfg *config, log *slog.Logger, mx *obs.Metrics, dialOpts []grpc.DialOption) (gateway.Authenticator, func(), error) {
	if cfg.AuthService.Addr == "" {
		log.Warn("使用静态 token 表:无法吊销、没有过期,只允许用于开发联调")
		return gateway.StaticTokens(cfg.Tokens), func() {}, nil
	}

	c, err := authclient.Dial(cfg.AuthService.Addr, authclient.Config{
		Timeout:     cfg.AuthService.Timeout.Std(),
		CacheTTL:    cfg.AuthService.CacheTTL.Std(),
		StaleTTL:    cfg.AuthService.StaleTTL.Std(),
		CacheSize:   cfg.AuthService.CacheSize,
		MaxInflight: cfg.AuthService.MaxInflight,
		Logger:      log,
	}, append(cfg.Auth.DialOptions(), dialOpts...)...)
	if err != nil {
		return nil, nil, err
	}
	wire.RegisterAuthClientMetrics(mx, c.Stats)
	log.Info("认证走独立认证服务", "addr", cfg.AuthService.Addr,
		"cache_ttl", cfg.AuthService.CacheTTL.Std(), "stale_ttl", cfg.AuthService.StaleTTL.Std())
	return c, func() {
		s := c.Stats()
		log.Info("认证统计", "hit", s.Hit, "miss", s.Miss, "stale", s.Stale,
			"upstream_err", s.Upstream, "rejected", s.Rejected)
		_ = c.Close()
	}, nil
}

// loadTLS 把配置里的证书路径变成 tls.Config。返回 nil 表示不启用 TLS。
//
// 只支持「两个文件都给」或「两个都不给」。给了一个是配置错误,不是「部分启用」——
// 半配置的 TLS 在运行时的表现是握手失败,而失败信息只出现在客户端那边。
//
// 证书轮换:当前是启动时加载一次,轮换靠滚动重启。要免重启的话在这里换成
// tls.Config.GetCertificate + 文件 mtime 检查;现在不做,因为多一种「证书从哪来」
// 的状态就多一处能出错的地方,而滚动重启在所有部署形态下都成立。
func (c *config) loadTLS() (*tls.Config, error) {
	if c.TLS.CertFile == "" && c.TLS.KeyFile == "" {
		return nil, nil
	}
	if c.TLS.CertFile == "" || c.TLS.KeyFile == "" {
		return nil, errors.New("tls.cert_file 与 tls.key_file 必须同时配置")
	}
	cert, err := tls.LoadX509KeyPair(c.TLS.CertFile, c.TLS.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("tls: 加载 %s / %s 失败: %w", c.TLS.CertFile, c.TLS.KeyFile, err)
	}
	minVer, err := tlsMinVersion(c.TLS.MinVersion)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   minVer,
		// WebSocket 的握手是 HTTP/1.1(不是 h2)。显式声明,免得浏览器
		// 在 ALPN 上猜出一个本服务端不实现的结果。
		NextProtos: []string{"http/1.1"},
	}, nil
}

// tlsMinVersion 把配置里的字符串翻成 crypto/tls 的常量。
//
// 不提供 1.0/1.1:它们已被 RFC 8996 弃用,而且 Go 在 1.22 之后默认就不谈判
// 低于 1.2 的版本 —— 开放成配置项只会让人误以为「支持」是真的。
func tlsMinVersion(s string) (uint16, error) {
	switch s {
	case "", "1.2":
		return tls.VersionTLS12, nil
	case "1.3":
		return tls.VersionTLS13, nil
	default:
		return 0, fmt.Errorf(`tls.min_version 只支持 "1.2" / "1.3",收到 %q`, s)
	}
}
