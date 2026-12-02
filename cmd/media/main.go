// Command media 是媒体上传/下载进程的入口。
//
// 独立进程而不是 core 的一部分:媒体的带宽特征(大流量、流式)与消息
// 进程完全不同,分开部署才不会「传一张图把发消息拖慢」。它无状态、
// 无数据库 —— 状态全部在对象存储里,扩容就是多起几个实例。
//
// 依赖两个外部系统:
//   - 认证服务(客户端 token → uid),与网关共用同一套 token;
//   - 对象存储(SeaweedFS S3 兼容面),key 前缀建议与归档分开,
//     生命周期(是否清理、清理到几岁)两边注定不同。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/archive"
	"github.com/plsenp/linkx/internal/clients/authclient"
	appconfig "github.com/plsenp/linkx/internal/config"
	"github.com/plsenp/linkx/internal/media"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/wire"
)

func main() {
	var cfgPath string
	flag.StringVar(&cfgPath, "config", "media.json", "配置文件路径")
	flag.Parse()
	if err := run(cfgPath); err != nil {
		slog.Error("media stopped", "err", err)
		os.Exit(1)
	}
}

type config struct {
	// Profile 是部署环境:"dev"(默认)或 "prod"。
	Profile string `json:"profile"`
	// BehindTLSProxy=true 表示本进程只监听回环/内网,由前面的 TLS 代理
	// 终止 TLS。media 没有内置 TLS:生产必须显式声明这一前提,否则拒绝
	// 启动 —— 「忘了配 TLS」和「刻意放在代理后」必须能区分开。
	BehindTLSProxy bool   `json:"behind_tls_proxy"`
	Listen         string `json:"listen"`

	// AuthService 与网关的配置段同形、同一个认证服务。客户端对网关和
	// 媒体服务出示同一个 token —— 认证边界只有一处。
	AuthService struct {
		Addr        string             `json:"addr"`
		Timeout     appconfig.Duration `json:"timeout"`
		CacheTTL    appconfig.Duration `json:"cache_ttl"`
		StaleTTL    appconfig.Duration `json:"stale_ttl"`
		CacheSize   int                `json:"cache_size"`
		MaxInflight int                `json:"max_inflight"`
	} `json:"auth_service"`

	// ObjectStore 的形状与 core/ingress 的 object_store 完全一致。
	// prefix 必须与归档的错开:GC 按前缀扫描,共前缀等于媒体被当成
	// 归档清理掉。
	ObjectStore archive.S3Config `json:"object_store"`

	// MaxBytes 是单个上传上限,默认 20MB。
	MaxBytes int64 `json:"max_bytes"`
	// Timeout 是单个请求时限,默认 60s。
	Timeout appconfig.Duration `json:"timeout"`
	// MaxInflightPerUID 是单用户并发上限,默认 4。
	MaxInflightPerUID int `json:"max_inflight_per_uid"`

	LogLevel string `json:"log_level"`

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
	if c.Profile == "prod" && !c.BehindTLSProxy {
		return errors.New("profile=prod 要求 behind_tls_proxy=true:" +
			"media 没有内置 TLS,token 与媒体流必须由前置 TLS 代理终止")
	}
	if c.Listen == "" {
		c.Listen = ":8200"
	}
	if c.AuthService.Addr == "" {
		return errors.New("auth_service.addr 不能为空:media 必须走独立认证服务,不存在静态 token 表的降级 —— 客户端对网关出示什么 token,对媒体就出示什么")
	}
	if c.AuthService.Timeout <= 0 {
		c.AuthService.Timeout = appconfig.Duration(500 * time.Millisecond)
	}
	if c.ObjectStore.Endpoint == "" || c.ObjectStore.Bucket == "" {
		return errors.New("object_store.endpoint 与 bucket 必填")
	}
	if c.ObjectStore.Prefix == "" {
		c.ObjectStore.Prefix = "media"
	}
	if c.LogLevel == "" {
		c.LogLevel = "info"
	}
	// 老配置里的 log_level 继续生效:obs 没显式配置时沿用。
	if c.Obs.Logs.Level == "" {
		c.Obs.Logs.Level = c.LogLevel
	}
	// media 之前漏了这一步:obs.Settings 的 service 为空时,日志/指标/trace
	// 都没有 service.name,在采集端无法与其它进程区分。
	c.Obs.SetDefaults("linkx-media")
	return nil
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

	rt, log, err := app.InitObs(rootCtx, "linkx-media", cfg.Obs)
	if err != nil {
		return err
	}
	defer rt.Shutdown()

	// 证书先加载:配错是部署时能立刻发现的错(与 gateway 同一立场)。
	blob, err := archive.NewS3(rootCtx, cfg.ObjectStore)
	if err != nil {
		return err
	}

	// authclient.Client 的 Authenticate(ctx, token, device) 比媒体接口
	// 多一个 device —— HTTP 请求里没有这个概念,适配收窄在 cmd 侧,
	// media 包不必知道 device 的存在。
	auth, err := authclient.Dial(cfg.AuthService.Addr, authclient.Config{
		Timeout:     cfg.AuthService.Timeout.Std(),
		CacheTTL:    cfg.AuthService.CacheTTL.Std(),
		StaleTTL:    cfg.AuthService.StaleTTL.Std(),
		CacheSize:   cfg.AuthService.CacheSize,
		MaxInflight: cfg.AuthService.MaxInflight,
		Logger:      log,
	})
	if err != nil {
		return err
	}
	wire.RegisterAuthClientMetrics(rt.Metrics(), auth.Stats)
	defer func() {
		s := auth.Stats()
		log.Info("认证统计", "hit", s.Hit, "miss", s.Miss, "stale", s.Stale,
			"upstream_err", s.Upstream, "rejected", s.Rejected)
		_ = auth.Close()
	}()

	h, err := media.New(media.Config{
		Auth: media.AuthenticatorFunc(func(ctx context.Context, token string) (int64, error) {
			return auth.Authenticate(ctx, token, "")
		}),
		Blob:              blobAdapter{blob},
		MaxBytes:          cfg.MaxBytes,
		Timeout:           cfg.Timeout.Std(),
		MaxInflightPerUID: cfg.MaxInflightPerUID,
		Logger:            log,
	})
	if err != nil {
		return err
	}

	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           h.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		// 写超时不设:媒体响应是流式传输,慢网络下固定超时会截断,
		// 真正的上限由每个请求的 ctx(media.Config.Timeout)控制。
	}

	errCh := make(chan error, 1)
	go func() {
		log.Info("media listening", "addr", cfg.Listen,
			"auth", cfg.AuthService.Addr, "bucket", cfg.ObjectStore.Bucket,
			"prefix", cfg.ObjectStore.Prefix, "max_bytes", cfg.MaxBytes)
		errCh <- srv.ListenAndServe()
	}()

	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-errCh:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-sigCtx.Done():
	}

	sctx, scancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer scancel()
	return srv.Shutdown(sctx)
}

// blobAdapter 把 archive.S3 的错误语义翻成 media 的。
//
// media 刻意不 import archive(归档与媒体是两个生命周期不同的子系统),
// 但下载路径必须能区分「对象不存在」(404)与「存储故障」(502):
// 直接透传 archive 的错误会让 media 的 errors.Is(err, media.ErrNotFound)
// 永远为 false,存储故障被当成 404 返回给客户端。
type blobAdapter struct{ *archive.S3 }

func (b blobAdapter) Stat(ctx context.Context, key string) (int64, error) {
	n, err := b.S3.Stat(ctx, key)
	if errors.Is(err, archive.ErrNotFound) {
		return 0, media.ErrNotFound
	}
	return n, err
}

func (b blobAdapter) GetRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, int64, error) {
	rc, size, err := b.S3.GetRange(ctx, key, start, length)
	if err != nil {
		if errors.Is(err, archive.ErrNotFound) {
			return nil, 0, media.ErrNotFound
		}
		if errors.Is(err, archive.ErrRangeNotSatisfiable) {
			return nil, size, media.ErrRangeNotSatisfiable
		}
		return nil, size, err
	}
	return rc, size, nil
}

func (b blobAdapter) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.S3.Put(ctx, key, r, size)
}
