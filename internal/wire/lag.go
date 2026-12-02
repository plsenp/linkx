package wire

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/internal/obs"
)

// StartKafkaLagReporter 起一个后台刷新器,定期把消费组 lag 写进指标。
//
// lag = 分区末端 offset - 组已提交 offset。三个消费组(store / pusher /
// sequencer)各自的 lag 是「消费跟不跟得上」的第一手信号:没有它,消费
// 变慢只能等用户抱怨,容量规划也没有依据。
//
// 用 kadm 而不是自己拼 OffsetFetch/ListOffsets:组协议版本、成员分配、
// 「未提交位点」这些语义都在 kadm.Lag 里处理过了,自己拼等于把 Kafka
// 协议细节抄一遍。
//
// 返回 stop:取消刷新并关闭 Kafka 客户端。进程关停时必须调用,否则
// 每秒一个 ticker 的 goroutine 会拖住退出。
func StartKafkaLagReporter(ctx context.Context, brokers, groups []string, mx *obs.Metrics, interval time.Duration, log *slog.Logger) func() {
	if mx == nil || len(brokers) == 0 || len(groups) == 0 {
		return func() {}
	}
	if interval <= 0 {
		interval = 15 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...))
	if err != nil {
		log.Warn("kafka lag reporter disabled: new client failed", "err", err)
		return func() {}
	}
	adm := kadm.NewClient(cl)

	perPartition := mx.GaugeVec("kafka_consumer_lag",
		"消费组每个分区的 lag(末端 offset - 已提交 offset);-1 表示查询失败。",
		"group", "topic", "partition")
	perGroup := mx.GaugeVec("kafka_consumer_lag_group",
		"消费组汇总 lag(分区之和);告警用这条。", "group", "topic")

	rctx, cancel := context.WithCancel(ctx)
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-rctx.Done():
				return
			case <-t.C:
			}
			qctx, qcancel := context.WithTimeout(rctx, 5*time.Second)
			lags, err := adm.Lag(qctx, groups...)
			qcancel()
			if err != nil {
				log.Warn("kafka lag refresh failed", "err", err)
				continue
			}
			for _, gl := range lags {
				if gl.DescribeErr != nil || gl.FetchErr != nil {
					log.Warn("kafka lag describe failed",
						"group", gl.Group, "describe_err", gl.DescribeErr, "fetch_err", gl.FetchErr)
					continue
				}
				for topic, parts := range gl.Lag {
					var sum int64
					for p, lag := range parts {
						perPartition.WithLabelValues(gl.Group, topic, strconv.Itoa(int(p))).Set(float64(lag.Lag))
						if lag.Lag > 0 {
							sum += lag.Lag
						}
					}
					perGroup.WithLabelValues(gl.Group, topic).Set(float64(sum))
				}
			}
		}
	}()

	return func() {
		cancel()
		cl.Close()
	}
}
