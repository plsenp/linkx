package seqrun

// 定序引擎的业务指标。与 store/pusher 的注册代码分开放:那两个属于入口服
// 务的依赖(internal/wire 的 metrics.go),而 sequencer 只有真正跑定序的
// 两个 cmd 需要 —— 放在 wire 会让只跑 ingress 的进程也链接 sequencer 类型。

import (
	"github.com/plsenp/linkx/internal/obs"
	seq "github.com/plsenp/linkx/internal/sequencer"
)

// RegisterSequencerMetrics 注册定序引擎的业务指标。
//
// stats 在每次抓取时调用一次,必须是低成本快照(seq.Runner.Stats 聚合
// 在线 worker 的原子计数,不持有热路径的锁)。形态 A(cmd/core 内嵌)与
// 形态 B(cmd/sequencer)共用这一份,指标名与 help 不会漂移。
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
	gauge("sequencer_pending_entries", "待持久化条目数(去重新增 + 事件新增 + 脏会话)。",
		func(s seq.Stats) int64 { return int64(s.PendingEntries) })
	counter("sequencer_backpressure_total", "待持久化状态达到硬上限、暂停消费的累计次数。",
		func(s seq.Stats) int64 { return s.Backpressure })
}
