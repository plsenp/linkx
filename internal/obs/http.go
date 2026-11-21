package obs

import (
	"net/http"
	"time"
)

// newMetricsServer 把指标与健康检查挂在独立端口上。
//
// 为什么独立端口而不是复用业务 HTTP/gRPC:
//   - /metrics 是给 Prometheus 抓取的内部接口,不该暴露在公网入口上;
//   - 进程可能没有其他 HTTP 端口(如 sequencer/store/pusher),统一一个
//     小端口让「每个进程都可观测」不依赖它是否恰好有 HTTP 服务。
func newMetricsServer(addr string, m *Metrics) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("/metrics", m.Handler())
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	// readyz 与 healthz 相同:进程内不做依赖探测。
	// 把「PG 连不上」硬编码成 readiness 失败,会让一次依赖抖动变成整批
	// 实例被摘除/重启;那是编排层该做的判断,不是进程自己。
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
}
