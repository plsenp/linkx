package wire

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/plsenp/linkx/internal/obs"
)

// StageObserver 是各子系统阶段耗时观测的统一接口。
//
// 各包(ingress/sequencer/store/gateway/pusher)在自己的 Config 里定义了
// 同签名的小接口,这里提供实现 —— 各包不为埋点 import Prometheus,wire 是
// 唯一知道指标长什么样的地方(依赖方向与各 Register*Metrics 一致)。
type StageObserver interface {
	Observe(stage string, d time.Duration)
}

// StageMetrics 在指定直方图上记录 stage 耗时。
//
// 所有阶段的桶统一用 obs.LatencyBuckets(0.5ms–10s):热路径在亚毫秒级,
// 而等 NATS 回复/Kafka 抖动在百毫秒级,一套桶要能同时看清两头。
func StageMetrics(mx *obs.Metrics, name, help string) StageObserver {
	if mx == nil {
		// 指标关闭的部署:返回 nil 接口,nil 接收者不会被调用
		// (各子系统都判 nil)。
		return nil
	}
	return stageObserver{h: mx.HistogramVec(name, help, obs.LatencyBuckets, "stage")}
}

type stageObserver struct{ h *prometheus.HistogramVec }

func (o stageObserver) Observe(stage string, d time.Duration) {
	o.h.WithLabelValues(stage).Observe(d.Seconds())
}
