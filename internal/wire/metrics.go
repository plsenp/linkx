package wire

// 入口服务依赖的领域指标(store 消费者、pusher 扇出)。放这里而不是各 cmd
// 各写一遍:内嵌形态 A(cmd/core)与独立形态 B(cmd/store、cmd/pusher)用的是
// 同一个实现,指标名与 help 必须逐字一致 —— 之前两处各写一份,help 文本
// 已经漂移过,而漂移会让告警规则在形态切换后静默失效。
//
// 定序引擎的指标不在这里:只有真正跑 sequencer 的 cmd 需要,放在
// internal/wire/seqrun(否则纯入口进程也会链接 sequencer 类型)。
//
// 采样侧只读各子系统的 Stats()(原子计数快照),不碰热路径。

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/plsenp/linkx/internal/clients/authclient"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/pusher"
	"github.com/plsenp/linkx/internal/store"
)

// RegisterStoreMetrics 注册落库消费者的业务指标。
// RegisterAuthClientMetrics 注册认证客户端的缓存/熔断指标。
//
// 缓存命中率是判断 CacheTTL 是否合理的唯一依据;熔断状态是「上游是不是
// 在持续失败」的开关信号 —— 两者原来只在进程退出时打一条 Info 日志。
func RegisterAuthClientMetrics(mx *obs.Metrics, stats func() authclient.Stats) {
	mx.CounterFunc("auth_client_hits_total", "认证缓存新鲜命中数。",
		func() float64 { return float64(stats().Hit) })
	mx.CounterFunc("auth_client_misses_total", "认证回源数(含单飞合并后的等待者)。",
		func() float64 { return float64(stats().Miss) })
	mx.CounterFunc("auth_client_stale_total", "上游失败时用过期缓存兜底的次数。",
		func() float64 { return float64(stats().Stale) })
	mx.CounterFunc("auth_client_upstream_failures_total", "上游失败且无缓存可用的次数。",
		func() float64 { return float64(stats().Upstream) })
	mx.CounterFunc("auth_client_rejected_total", "并发已满且等待超时的次数。",
		func() float64 { return float64(stats().Rejected) })
	mx.CounterFunc("auth_client_negative_hits_total", "负缓存命中数(确定性拒绝的短 TTL 缓存)。",
		func() float64 { return float64(stats().Negative) })
	mx.GaugeFunc("auth_client_breaker_open", "认证上游熔断是否处于冷却期(1/0)。",
		func() float64 {
			if stats().Breaker {
				return 1
			}
			return 0
		})
}

// RegisterPusherStageMetrics 注册 pusher 各阶段耗时直方图,并返回一个可注入
// pusher.Config.Observer 的实现。
//
// 这是「pusher 到底慢在哪」的直接证据:压测只能看到 push 端到端延迟,
// 分不出是查在线(Redis)、查成员(DB/缓存)还是网关 RPC 慢。
func RegisterPusherStageMetrics(mx *obs.Metrics) pusher.StageObserver {
	return pusherStageObserver{h: mx.HistogramVec("pusher_stage_seconds",
		"pusher 单条消息各阶段耗时(recipients/routes/push/total)。",
		obs.LatencyBuckets, "stage")}
}

type pusherStageObserver struct{ h *prometheus.HistogramVec }

func (o pusherStageObserver) Observe(stage string, d time.Duration) {
	o.h.WithLabelValues(stage).Observe(d.Seconds())
}

func RegisterStoreMetrics(mx *obs.Metrics, stats func() store.Stats) {
	mx.CounterFunc("store_stored_total", "落库成功的记录数。",
		func() float64 { return float64(stats().Stored) })
	mx.CounterFunc("store_duplicates_total", "主键去重吸收的重复记录数(offset 提交失败/重启的信号)。",
		func() float64 { return float64(stats().Duplicates) })
	mx.CounterFunc("store_invalid_total", "畸形记录数(上游 bug 的信号)。",
		func() float64 { return float64(stats().Invalid) })
	mx.CounterFunc("store_insert_permanent_errors_total",
		"永久错误(约束/数据异常)被跳过并计入死信的记录数(>0 表示数据缺失)。",
		func() float64 { return float64(stats().Dead) })
}

// RegisterConvMetrics 注册 outbox relay 的指标。
//
// outbox_dead_total > 0 表示有事件超过重试上限被放弃:状态变更已经提交、
// 事件却永久丢失,必须告警并人工补投。它不能只靠日志发现。
func RegisterConvMetrics(mx *obs.Metrics, stats func() conv.RelayStats) {
	mx.GaugeFunc("outbox_pending", "未投递+未死信的 outbox 积压量。",
		func() float64 { return float64(stats().Pending) })
	mx.CounterFunc("outbox_failed_total", "outbox 投递失败次数(含会重试的失败)。",
		func() float64 { return float64(stats().Failed) })
	mx.GaugeFunc("outbox_attempts", "积压 outbox 记录的累计尝试次数(重试压力)。",
		func() float64 { return float64(stats().Attempts) })
	mx.CounterFunc("outbox_dead_total",
		"超过重试上限进入死信的事件数(>0 表示有事件永久丢失,必须告警)。",
		func() float64 { return float64(stats().Dead) })
}

// RegisterIngressMetrics 注册写入口的业务指标。
//
// seq_timeouts 是「produce 成功但等 seq 回复超时」的累计次数:它是 NATS
// 丢回复 / sequencer 慢的合并信号。nats_connected 是当前连接状态 ——
// NATS 断连时 Send 会 fail-fast,客户端看到的是可重试错误,监控要能看到根因。
func RegisterIngressMetrics(mx *obs.Metrics, stats func() (seqTimeouts int64, natsUp bool)) {
	mx.CounterFunc("ingress_seq_reply_timeouts_total",
		"produce 成功但等 seq 回复超时的累计次数。",
		func() float64 { n, _ := stats(); return float64(n) })
	mx.GaugeFunc("ingress_nats_connected",
		"NATS 是否处于连接状态(1=已连接,0=断连)。",
		func() float64 {
			_, up := stats()
			if up {
				return 1
			}
			return 0
		})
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
	mx.CounterFunc("pusher_dead_total", "路由重试预算耗尽被放弃的消息数。",
		func() float64 { return float64(stats().Dead) })
	mx.CounterFunc("pusher_push_budget_exhausted_total",
		"推送预算耗尽、放弃本批剩余推送的消息数。",
		func() float64 { return float64(stats().BudgetExhausted) })
	mx.CounterFunc("pusher_offline_events_total", "发出的离线触达事件数(按收件人计)。",
		func() float64 { return float64(stats().OfflineEvents) })
}
