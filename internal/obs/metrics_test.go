package obs

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// 业务代码通过 Metrics 注册自定义指标;Handler 输出 Prometheus 文本格式,
// 进程级采集器(go_*/process_*)也必须在。
func TestMetricsHandlerAndBusinessMetrics(t *testing.T) {
	m := NewMetrics()
	ok := m.Counter("ingress_send_total", "消息入口收到的发送请求数。")
	ok.Inc()
	fail := m.CounterVec("ingress_send_errors_total", "按错误类型分。", "reason")
	fail.WithLabelValues("reply_timeout").Add(2)
	m.GaugeFunc("outbox_pending", "outbox 待投递条数。", func() float64 { return 3 })
	m.HistogramVec("relay_deliver_seconds", "relay 单条投递耗时。", LatencyBuckets, "kind").
		WithLabelValues("conv_event").Observe(0.01)

	srv := newMetricsServer("", m)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"linkx_ingress_send_total 1",
		`linkx_ingress_send_errors_total{reason="reply_timeout"} 2`,
		"linkx_outbox_pending 3",
		"linkx_relay_deliver_seconds_bucket",
		"go_goroutines", // 进程级采集器
		"process_cpu_seconds_total",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics 缺 %q", want)
		}
	}
}

// 指标命名空间只加一次:调用方已经写了 linkx_ 前缀时不重复。
func TestMetricsNamePrefix(t *testing.T) {
	m := NewMetrics()
	m.Counter("linkx_already_prefixed_total", "x")
	body := scrapeMetrics(t, m)
	if strings.Contains(body, "linkx_linkx_") {
		t.Fatal("前缀被重复添加")
	}
	if !strings.Contains(body, "linkx_already_prefixed_total") {
		t.Fatal("指标名丢了")
	}
}

// /healthz 与 /readyz 只表示「进程还在」,不探测依赖。
func TestHealthz(t *testing.T) {
	m := NewMetrics()
	srv := newMetricsServer("", m)
	for _, path := range []string{"/healthz", "/readyz"} {
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ok") {
			t.Fatalf("%s: code=%d body=%q", path, rec.Code, rec.Body.String())
		}
	}
}
