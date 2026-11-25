package wire

// 业务指标的注册。放这里而不是各 cmd 各写一遍:内嵌形态 A(cmd/core)与
// 独立形态 B(cmd/sequencer、cmd/store、cmd/pusher)用的是同一个消费者实现,
// 指标名与 help 必须逐字一致 —— 之前两处各写一份,help 文本已经漂移过
// (sequencer_event_dedup_errors_total 一边写了">0 表示退化到内存窗口"),
// 而指标名/标签的漂移会让告警规则在形态切换后静默失效。
//
// 采样侧只读各子系统的 Stats()(原子计数快照),不碰热路径。

import (
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/pusher"
	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/plsenp/linkx/internal/store"
)

// RegisterSequencerMetrics 注册定序引擎的业务指标。
//
// stats 在每次抓取时调用一次,必须是低成本快照(seq.Runner.Stats 聚合
// 在线 worker 的原子计数,不持有热路径的锁)。
func RegisterSequencerMetrics(mx *obs.Metrics, stats func() seq.Stats) {
	counter := func(name, help string, f func(seq.Stats) int64) {
		mx.CounterFunc(name, help, func() float64 { return float64(f(stats())) })
	}
	gauge := func(name, help string, f func(seq.Stats) int64) {
		mx.GaugeFunc(name, help, func() float64 { return float64(f(stats())) })
	}

	counter("sequencer_processed_total", "已定序的 raw 记录数。",
		func(s seq.Stats) int64 { return s.Processed })
	counter("sequencer_duplicates_total", "去重命中的记录数(重发/重投)。",
		func(s seq.Stats) int64 { return s.Duplicates })
	counter("sequencer_invalid_total", "畸形记录数(不占 seq)。",
		func(s seq.Stats) int64 { return s.Invalid })
	counter("sequencer_snapshots_total", "成功持久化的快照数。",
		func(s seq.Stats) int64 { return s.Snapshots })
	counter("sequencer_snapshot_failures_total", "失败的快照数(PG 抖动信号)。",
		func(s seq.Stats) int64 { return s.SnapshotFailures })
	counter("sequencer_event_dedup_errors_total", "持久去重查询失败次数(>0 表示退化到内存窗口)。",
		func(s seq.Stats) int64 { return s.EventDedupErrors })
	gauge("sequencer_dedup_entries", "内存去重表条目数。",
		func(s seq.Stats) int64 { return int64(s.DedupEntries) })
	gauge("sequencer_inflight", "已 emit 未确认的 kafka-seq 记录数。",
		func(s seq.Stats) int64 { return int64(s.Inflight) })
}

// RegisterStoreMetrics 注册落库消费者的业务指标。
func RegisterStoreMetrics(mx *obs.Metrics, stats func() store.Stats) {
	mx.CounterFunc("store_stored_total", "落库成功的记录数。",
		func() float64 { return float64(stats().Stored) })
	mx.CounterFunc("store_duplicates_total", "主键去重吸收的重复记录数(offset 提交失败/重启的信号)。",
		func() float64 { return float64(stats().Duplicates) })
	mx.CounterFunc("store_invalid_total", "畸形记录数(上游 bug 的信号)。",
		func() float64 { return float64(stats().Invalid) })
}

// RegisterPusherMetrics 注册扇出侧的业务指标。
func RegisterPusherMetrics(mx *obs.Metrics, stats func() pusher.Stats) {
	mx.CounterFunc("pusher_messages_total", "处理的消息数。",
		func() float64 { return float64(stats().Messages) })
	mx.CounterFunc("pusher_delivered_total", "成功推送的收件人次。",
		func() float64 { return float64(stats().Delivered) })
	mx.CounterFunc("pusher_failed_total", "推送失败人次。",
		func() float64 { return float64(stats().Failed) })
	mx.CounterFunc("pusher_offline_total", "收件人不在线的次数。",
		func() float64 { return float64(stats().Offline) })
	mx.CounterFunc("pusher_no_route_total", "收件人没有可用网关的次数。",
		func() float64 { return float64(stats().NoRoute) })
	mx.CounterFunc("pusher_dead_total", "超过重试预算被放弃的批次数。",
		func() float64 { return float64(stats().Dead) })
}
