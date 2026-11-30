// Package obs 是进程的可观测性装配层:日志(slog)、指标(Prometheus)、
// 链路追踪(OpenTelemetry)三件事的统一入口。
//
// 为什么需要一个包而不是各 cmd 自己配:
//
//   - 三者共用同一份「服务名 / 实例 / 采样率」配置,分开配一定会漂移;
//   - 日志要带 trace_id、trace 要给服务名、指标要按 RPC 维度聚合 —— 它们的
//     上下文必须来自同一个地方,否则同一次请求在三处对不上;
//   - 关停时必须先把采样到的 span flush 掉再退出,每个进程都要做一次。
//
// 设计约束:
//
//   - **默认零开销**:不配 metrics.listen 就不开端口;不配 traces.endpoint
//     就不建 provider(span 是 no-op),不写盘、不联网。
//   - 不引入额外的全局单例:registry / provider 由 Setup 创建并返回;
//     只按各库的约定设置 slog 默认 logger 与 otel 全局 provider/propagator。
//   - OTLP 走 HTTP/JSON 而不用官方 exporter:缓存里可用的 otlptracehttp
//     版本与 otel sdk 1.46 不匹配,而 OTLP/HTTP JSON 是稳定的小协议
//     (见 otlpjson.go)。将来换官方 exporter 只需替换 SpanExporter 实现。
package obs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	appconfig "github.com/plsenp/linkx/internal/config"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

// Settings 是被嵌进各进程配置里的观测配置块。JSON 形状:
//
//	"obs": {
//	  "service": "linkx-core",
//	  "instance": "core-1",
//	  "logs":    {"level": "info", "format": "json"},
//	  "metrics": {"listen": "127.0.0.1:59701"},
//	  "traces":  {"enabled": true, "endpoint": "http://127.0.0.1:4318",
//	              "sample_ratio": 0.1, "timeout": "3s"}
//	}
type Settings struct {
	// Service 是 service.name;空时用 cmd 传入的默认值(进程名)。
	Service string `json:"service"`
	// Instance 是 service.instance.id;多实例部署时应各不相同。
	Instance string `json:"instance"`

	Logs    LogsConfig    `json:"logs"`
	Metrics MetricsConfig `json:"metrics"`
	Traces  TracesConfig  `json:"traces"`
}

// LogsConfig 是日志配置。
type LogsConfig struct {
	// Level 是 debug / info / warn / error,默认 info。
	Level string `json:"level"`
	// Format 是 text(默认,本地可读)或 json(采集端友好)。
	Format string `json:"format"`
}

// MetricsConfig 是指标配置。
type MetricsConfig struct {
	// Listen 是 /metrics、/healthz、/readyz 的 HTTP 监听地址。
	// 空 = 不开端口(指标仍会采集,测试里可以拿 Handler 直接读)。
	Listen string `json:"listen"`
}

// TracesConfig 是链路追踪配置。
type TracesConfig struct {
	// Enabled 为 false 时即使配了 endpoint 也不建 provider。
	Enabled bool `json:"enabled"`
	// Endpoint 是 OTLP/HTTP 的 base URL(如 http://127.0.0.1:4318),
	// 实际 POST 到 <endpoint>/v1/traces。
	Endpoint string `json:"endpoint"`
	// SampleRatio 是 0..1 的头部采样比例,默认 0.1;父级已采样时跟随父级。
	SampleRatio float64 `json:"sample_ratio"`
	// Timeout 是单次 OTLP 导出的上限,默认 3s。
	Timeout appconfig.Duration `json:"timeout"`
	// Headers 是导出请求附带的 HTTP 头(如 Authorization)。
	Headers map[string]string `json:"headers"`
}

// SetDefaults 填默认值。defaultService 由调用方传进程名(如 "linkx-core")。
func (s *Settings) SetDefaults(defaultService string) {
	if s.Service == "" {
		s.Service = defaultService
	}
	if s.Logs.Level == "" {
		s.Logs.Level = "info"
	}
	if s.Logs.Format == "" {
		s.Logs.Format = "text"
	}
	if s.Traces.SampleRatio <= 0 {
		s.Traces.SampleRatio = 0.1
	}
	if s.Traces.SampleRatio > 1 {
		s.Traces.SampleRatio = 1
	}
	if s.Traces.Timeout <= 0 {
		s.Traces.Timeout = appconfig.Duration(3 * time.Second)
	}
}

// MetricsOn 表示是否配置了指标暴露端口。
func (s Settings) MetricsOn() bool { return s.Metrics.Listen != "" }

// TracesOn 表示是否启用链路追踪。
func (s Settings) TracesOn() bool { return s.Traces.Enabled && s.Traces.Endpoint != "" }

// Runtime 是一次 Setup 的结果:logger、指标 registry、tracer provider、
// 可选的指标 HTTP 端口。所有外露方法都可安全用于零值场景。
type Runtime struct {
	cfg      Settings
	log      *slog.Logger
	metrics  *Metrics
	tp       *sdktrace.TracerProvider
	tracer   trace.Tracer
	prop     propagation.TextMapPropagator
	httpSrv  *http.Server
	listener net.Listener

	// grpcFailed 只用于失败日志采样(2 的幂),不对外暴露。
	grpcFailed atomic.Int64
}

// Setup 按配置装配三件套。ctx 只用于初始化 provider。
func Setup(ctx context.Context, s Settings) (*Runtime, error) {
	s.SetDefaults(s.Service)
	log := NewLogger(s.Logs)
	slog.SetDefault(log)

	prop := propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, // W3C traceparent:跨 gRPC / Kafka / NATS 都用它
		propagation.Baggage{},
	)
	otel.SetTextMapPropagator(prop)

	tp, err := newTracerProvider(ctx, s)
	if err != nil {
		return nil, fmt.Errorf("obs: tracer: %w", err)
	}

	r := &Runtime{
		cfg:     s,
		log:     log,
		metrics: NewMetrics(),
		tp:      tp,
		prop:    prop,
		tracer:  tracerFor(tp),
	}
	if s.MetricsOn() {
		lis, err := net.Listen("tcp", s.Metrics.Listen)
		if err != nil {
			if tp != nil {
				_ = tp.Shutdown(context.WithoutCancel(ctx))
			}
			return nil, fmt.Errorf("obs: listen %s: %w", s.Metrics.Listen, err)
		}
		r.listener = lis
		r.httpSrv = newMetricsServer(lis.Addr().String(), r.metrics)
		log.Info("metrics listening", "addr", lis.Addr().String())
	}
	if tp == nil {
		log.Info("traces disabled", "reason", "traces.enabled=false 或 endpoint 为空")
	} else {
		log.Info("traces enabled", "endpoint", s.Traces.Endpoint,
			"sample_ratio", s.Traces.SampleRatio, "service", s.Service, "instance", s.Instance)
	}
	return r, nil
}

// Log 返回进程 logger(已注入 slog 默认)。
func (r *Runtime) Log() *slog.Logger { return r.log }

// Metrics 返回指标句柄(业务代码注册自定义指标用)。
func (r *Runtime) Metrics() *Metrics { return r.metrics }

// Tracer 返回当前 provider 下的 tracer;追踪未启用时是 no-op tracer。
func (r *Runtime) Tracer(name string) trace.Tracer { return tracerFor(r.tp, name) }

// HasHTTP 表示是否配置了指标 HTTP 端口。
func (r *Runtime) HasHTTP() bool { return r.listener != nil }

// ServeHTTP 在 Setup 预绑定的监听上提供 /metrics、/healthz、/readyz。
// 正常关停返回 nil。绑定失败在 Setup 阶段就会报错,这里只会返回运行期错误。
func (r *Runtime) ServeHTTP() error {
	if r.httpSrv == nil {
		return nil
	}
	if err := r.httpSrv.Serve(r.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// RunHTTP 在后台提供 /metrics、/healthz、/readyz;未配置端口时什么也不做。
//
// 服务错误只记日志:指标面挂了不应该让业务进程退出 —— 它是旁路,
// 而健康检查的可用性由编排层判断。
func (r *Runtime) RunHTTP() {
	if r == nil || !r.HasHTTP() {
		return
	}
	go func() {
		if err := r.ServeHTTP(); err != nil && r.log != nil {
			r.log.Warn("obs http stopped", "err", err)
		}
	}()
}

// Close flush span 并关停 HTTP 端口。幂等,可重复调用。
func (r *Runtime) Close(ctx context.Context) error {
	var errs []error
	if r.httpSrv != nil {
		if err := r.httpSrv.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
		r.httpSrv = nil
	}
	if r.tp != nil {
		if err := r.tp.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		}
		r.tp = nil
	}
	return errors.Join(errs...)
}

// Shutdown 是 Close 的「关停时用」版本:带 5s 预算,失败只记日志不返回错误
// (进程正在退出,没有地方处理它)。用 `defer rt.Shutdown()` 即可。
func (r *Runtime) Shutdown() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.Close(ctx); err != nil && r.log != nil {
		r.log.Warn("obs shutdown", "err", err)
	}
}

// ServerOptions 返回 gRPC 服务端所需的拦截器选项(指标 + trace + 错误日志)。
func (r *Runtime) ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{grpc.ChainUnaryInterceptor(r.unaryServerInterceptor())}
}

// DialOptions 返回 gRPC 客户端所需选项(trace 注入 + 客户端指标)。
func (r *Runtime) DialOptions() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithChainUnaryInterceptor(r.unaryClientInterceptor())}
}

// ServerOptionsFor 把调用方已有的 ServerOption 与 observability 的合并。
//
// 顺序:观测拦截器在最外层(先建 span,内层拦截器的日志才带 trace_id),
// 调用方的鉴权拦截器在里层。
func ServerOptionsFor(base []grpc.ServerOption, rt *Runtime) []grpc.ServerOption {
	if rt == nil {
		return base
	}
	out := make([]grpc.ServerOption, 0, len(base)+1)
	out = append(out, rt.ServerOptions()...) // 先应用 = 最外层
	out = append(out, base...)
	return out
}

// DialOptionsFor 把调用方已有的 DialOption 与 observability 的合并。
func DialOptionsFor(base []grpc.DialOption, rt *Runtime) []grpc.DialOption {
	if rt == nil {
		return base
	}
	out := make([]grpc.DialOption, 0, len(base)+1)
	out = append(out, rt.DialOptions()...) // 先应用 = 最外层,保证 trace 注入
	out = append(out, base...)
	return out
}
