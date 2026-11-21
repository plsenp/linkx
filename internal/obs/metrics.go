package obs

import (
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// metricPrefix 是所有指标的命名空间。统一前缀才能在一个 /metrics 里
// 把本进程的指标与其他组件的指标分开(采集端按前缀做路由)。
const metricPrefix = "linkx_"

// LatencyBuckets 是 RPC / 投递耗时的 histogram 桶(秒)。
//
// 从 0.5ms 到 10s:热路径(presence/校验)在亚毫秒级,而 Kafka produce
// 抖动、PG 慢查询在百毫秒到秒级,一个桶集要能同时看清这两种。
var LatencyBuckets = []float64{
	0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
	0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

// Metrics 是一个独立的 Prometheus registry。
//
// 不用 prometheus.DefaultRegisterer:那个是进程级全局单例,测试里多次建
// Runtime 会因「指标重复注册」panic;独立 registry 也让「一次 Setup 一个
// 世界」的语义更清楚。
type Metrics struct {
	reg *prometheus.Registry

	// gRPC 服务端 / 客户端 RED 指标。字段私有,由拦截器通过下面的
	// observe* 方法更新,避免各调用点手写标签顺序。
	grpcServerStarted  *prometheus.CounterVec
	grpcServerHandled  *prometheus.CounterVec
	grpcServerLatency  *prometheus.HistogramVec
	grpcServerInflight *prometheus.GaugeVec
	grpcClientStarted  *prometheus.CounterVec
	grpcClientHandled  *prometheus.CounterVec
	grpcClientLatency  *prometheus.HistogramVec
}

// NewMetrics 建 registry,注册进程级采集器与 gRPC 指标。
func NewMetrics() *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	m := &Metrics{reg: reg}

	m.grpcServerStarted = m.CounterVec("grpc_server_started_total",
		"服务端已开始的 RPC 数。", "service", "method")
	m.grpcServerHandled = m.CounterVec("grpc_server_handled_total",
		"服务端已结束的 RPC 数,按 gRPC 状态码分。", "service", "method", "code")
	m.grpcServerInflight = m.GaugeVec("grpc_server_inflight_requests",
		"服务端正在处理中的 RPC 数。", "service")
	m.grpcServerLatency = m.HistogramVec("grpc_server_handling_seconds",
		"服务端 RPC 处理耗时(秒)。", LatencyBuckets, "service", "method")

	m.grpcClientStarted = m.CounterVec("grpc_client_started_total",
		"客户端已发起的 RPC 数。", "service", "method")
	m.grpcClientHandled = m.CounterVec("grpc_client_handled_total",
		"客户端已结束的 RPC 数,按 gRPC 状态码分。", "service", "method", "code")
	m.grpcClientLatency = m.HistogramVec("grpc_client_handling_seconds",
		"客户端 RPC 往返耗时(秒)。", LatencyBuckets, "service", "method")
	return m
}

// Handler 返回 /metrics 的 HTTP handler。
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

// MustRegister 暴露给业务代码注册自定义指标(会 panic 于重复/非法指标,
// 与 Prometheus 生态的惯例一致 —— 指标定义错误应该在启动期炸掉)。
func (m *Metrics) MustRegister(cs ...prometheus.Collector) {
	m.reg.MustRegister(cs...)
}

// Counter 建并注册一个 Counter。
func (m *Metrics) Counter(name, help string) prometheus.Counter {
	c := prometheus.NewCounter(prometheus.CounterOpts{Name: m.name(name), Help: help})
	m.reg.MustRegister(c)
	return c
}

// CounterVec 建并注册一个带标签的 Counter。
func (m *Metrics) CounterVec(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Name: m.name(name), Help: help}, labels)
	m.reg.MustRegister(c)
	return c
}

// Gauge 建并注册一个 Gauge。
func (m *Metrics) Gauge(name, help string) prometheus.Gauge {
	g := prometheus.NewGauge(prometheus.GaugeOpts{Name: m.name(name), Help: help})
	m.reg.MustRegister(g)
	return g
}

// GaugeVec 建并注册一个带标签的 Gauge。
func (m *Metrics) GaugeVec(name, help string, labels ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: m.name(name), Help: help}, labels)
	m.reg.MustRegister(g)
	return g
}

// GaugeFunc 用一个回调实现 Gauge。适合把已有 Stats() 计数器暴露出来,
// 不必在每个写入点加埋点。
func (m *Metrics) GaugeFunc(name, help string, f func() float64) prometheus.GaugeFunc {
	g := prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: m.name(name), Help: help}, f)
	m.reg.MustRegister(g)
	return g
}

// CounterFunc 用回调实现 Counter,适合把已有的单调 Stats 暴露成
// `..._total` 指标,不必在每个写入点加埋点。
func (m *Metrics) CounterFunc(name, help string, f func() float64) prometheus.CounterFunc {
	c := prometheus.NewCounterFunc(prometheus.CounterOpts{Name: m.name(name), Help: help}, f)
	m.reg.MustRegister(c)
	return c
}

// HistogramVec 建并注册一个带标签的 Histogram。
func (m *Metrics) HistogramVec(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    m.name(name),
		Help:    help,
		Buckets: buckets,
	}, labels)
	m.reg.MustRegister(h)
	return h
}

// name 补命名空间;调用方已经写了 linkx_ 前缀时不重复加。
func (m *Metrics) name(n string) string {
	if strings.HasPrefix(n, metricPrefix) {
		return n
	}
	return metricPrefix + n
}

// ---- gRPC 拦截器用的埋点(标签顺序在 metrics.go 一处定义) ----

func (m *Metrics) serverStart(service, method string) {
	m.grpcServerStarted.WithLabelValues(service, method).Inc()
	m.grpcServerInflight.WithLabelValues(service).Inc()
}

func (m *Metrics) serverEnd(service, method, code string, d time.Duration) {
	m.grpcServerInflight.WithLabelValues(service).Dec()
	m.grpcServerHandled.WithLabelValues(service, method, code).Inc()
	m.grpcServerLatency.WithLabelValues(service, method).Observe(d.Seconds())
}

func (m *Metrics) clientStart(service, method string) {
	m.grpcClientStarted.WithLabelValues(service, method).Inc()
}

func (m *Metrics) clientEnd(service, method, code string, d time.Duration) {
	m.grpcClientHandled.WithLabelValues(service, method, code).Inc()
	m.grpcClientLatency.WithLabelValues(service, method).Observe(d.Seconds())
}
