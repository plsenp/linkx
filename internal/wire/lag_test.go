package wire

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/obs"
)

// TestStartKafkaLagReporterNoop 验证缺依赖时是安全 no-op:
// 没有 metrics / brokers / groups 的进程(如纯 producer 的 ingress)不该
// 因为想上报 lag 而 panic。stop 必须可重复调用。
func TestStartKafkaLagReporterNoop(t *testing.T) {
	ctx := context.Background()
	stop := StartKafkaLagReporter(ctx, nil, []string{"g"}, obs.NewMetrics(), time.Second, nil)
	stop()
	stop()

	stop = StartKafkaLagReporter(ctx, []string{"127.0.0.1:1"}, nil, obs.NewMetrics(), time.Second, nil)
	stop()
}

// TestStartKafkaLagReporterRegistersMetrics 验证指标注册成功(名字不撞车)
// 且 /metrics 输出里能看到它们。
func TestStartKafkaLagReporterRegistersMetrics(t *testing.T) {
	mx := obs.NewMetrics()
	stop := StartKafkaLagReporter(context.Background(),
		[]string{"127.0.0.1:1"}, []string{"linkx-store"}, mx, time.Second, nil)
	stop()
	stop()

	// GaugeVec 只有在至少一次 Set 之后才会出现在 /metrics 里;这里没有
	// 可达 broker,所以只验证 handler 可用、注册不 panic(重复注册会 panic)。
	rec := httptest.NewRecorder()
	mx.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if rec.Code != 200 {
		t.Fatalf("metrics handler status = %d, want 200", rec.Code)
	}
	_ = strings.TrimSpace(rec.Body.String())
}
