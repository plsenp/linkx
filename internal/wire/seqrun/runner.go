// Package seqrun 是定序引擎(sequencer)的进程级装配:调参块 → Worker 配置、
// kafkarun Runner 的构造、业务指标注册。
//
// 单独成子包而不是留在 internal/wire:纯入口进程(cmd/ingress)只 import
// wire 装配入口服务,不该因此把 Kafka 定序引擎(以及 kafkarun/franz-go)
// 链接进来。wire 只依赖"入口服务需要什么",seqrun 只被真正跑 sequencer 的
// 两个 cmd(core / sequencer)引用。
package seqrun

import (
	"fmt"
	"log/slog"
	"time"

	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/plsenp/linkx/internal/sequencer/adapter/kafkarun"
	"github.com/plsenp/linkx/internal/wire"
)

// workerConfig 把调参块翻成 sequencer.Worker 的配置。
//
// DeliveryTimeout 故意不在这里:它由 kafkarun 的 producer 决定,worker 侧会
// 从这里推导去重窗口下界(见 kafkarun.NewRunner)。
func workerConfig(s wire.SequencerTuning, log *slog.Logger, stages seq.StageObserver) seq.Config {
	return seq.Config{
		DedupWindow:       s.DedupWindow.Std(),
		SnapshotInterval:  s.SnapshotInterval.Std(),
		ShutdownTimeout:   s.ShutdownTimeout.Std(),
		PersistTimeout:    s.PersistTimeout.Std(),
		MaxConvs:          s.MaxConvs,
		QueueBatches:      s.QueueBatches,
		QueueMaxBytes:     s.QueueMaxBytes,
		MaxPendingEntries: s.MaxPendingEntries,
		EventDedupRetain:  s.EventDedupRetain.Std(),
		Observer:          stages,
		Logger:            log,
	}
}

// NewRunner 把完全相同的 kafkarun 装配收在一处:cmd/core(内嵌 sequencer)
// 与 cmd/sequencer(独立进程)都调它。两份配置曾经漂移过(一边忘了
// Partitions),这类字段映射没有理由各写一遍。
func NewRunner(
	k wire.Kafka,
	t wire.SequencerTuning,
	stages seq.StageObserver,
	sessionTimeout time.Duration,
	producerLinger time.Duration,
	st seq.Store,
	rep seq.Replier,
	log *slog.Logger,
) (*kafkarun.Runner, error) {
	// 先校验容量再建 Runner:创建失败路径上的 Close 需要 ctx,而这里没有
	// 可用的 ctx —— 把校验前置最简单。
	convMB, queueMB := capacityCeilingMB(k, t)
	if err := validateMemoryCeiling(convMB, queueMB, t.MaxMemoryMB); err != nil {
		return nil, err
	}
	if err := validateTimeouts(t.PersistTimeout.Std(), t.ShutdownTimeout.Std(), rebalanceTimeout); err != nil {
		return nil, err
	}
	r, err := kafkarun.NewRunner(kafkarun.Config{
		Brokers:        k.Brokers,
		Group:          k.ConsumerGroup,
		InstanceID:     k.InstanceID,
		RawTopic:       k.RawTopic,
		SeqTopic:       k.SeqTopic,
		Partitions:     k.PartitionCount,
		SessionTimeout: sessionTimeout,
		ProducerLinger: producerLinger,
		Worker:         workerConfig(t, log, stages),
	}, st, rep, log)
	if err != nil {
		return nil, err
	}
	log.Info("sequencer capacity",
		"partitions", k.PartitionCount,
		"max_convs_per_partition", t.MaxConvs,
		"conv_cache_ceiling_mb", convMB,
		"queue_batches_per_partition", t.QueueBatches,
		"queue_max_bytes_per_partition", t.QueueMaxBytes,
		"raw_queue_ceiling_mb", queueMB,
		"max_pending_entries_per_partition", t.MaxPendingEntries,
		"dedup_window", t.DedupWindow.Std(),
		"producer_buffer_mb", kafkarun.ProducerMaxBufferedBytes>>20,
	)
	return r, nil
}

// rebalanceTimeout 是 kgo 默认的 RebalanceTimeout。
//
// 它是「revoke 回调 + 最终快照」能用的总时间。我们没显式改它(默认 60s),
// 所以 shutdown_timeout 必须显著小于它,否则 rebalance 会被 kgo 判超时。
const rebalanceTimeout = 60 * time.Second

// validateTimeouts 校验逐层超时关系:persist ≤ shutdown < rebalance。
//
// 反过来的后果很具体:shutdown 比 persist 短,stop() 里等最终快照永远
// 等不完(关停被拖长);shutdown 接近 rebalance 超时,kgo 会把整个 rebalance
// 判超时,新 owner 在旧 owner 还没写完快照时就开始重放。
func validateTimeouts(persist, shutdown, rebalance time.Duration) error {
	if persist <= 0 || shutdown <= 0 {
		return nil
	}
	if persist > shutdown {
		return fmt.Errorf(
			"sequencer 超时关系不合法:persist_timeout(%s) 必须 <= shutdown_timeout(%s),"+
				"否则关停时等不完最终快照", persist, shutdown)
	}
	if rebalance > 0 && shutdown >= rebalance {
		return fmt.Errorf(
			"sequencer 超时关系不合法:shutdown_timeout(%s) 必须 < rebalance 超时(%s),"+
				"否则 rebalance 会被判超时", shutdown, rebalance)
	}
	return nil
}

// validateMemoryCeiling 校验 sequencer 的缓存/队列在最坏情况下的内存上界。
//
// 默认配置算出约 70GB:它不是实际分配(队列通常几乎空、dirty 会话远少于
// MaxConvs),但配置被调大后只会表现为「压测时内存慢慢涨」。显式给
// max_memory_mb 后,超限直接拒绝启动 —— 把问题留在部署阶段而不是线上。
func validateMemoryCeiling(convMB, queueMB, limitMB int) error {
	if limitMB <= 0 {
		return nil
	}
	if total := convMB + queueMB; total > limitMB {
		return fmt.Errorf(
			"sequencer 内存上界 %dMB(conv 缓存 %dMB + 队列 %dMB)超过 max_memory_mb=%d:"+
				"调小 max_convs / queue_batches,或确认配额后调大 max_memory_mb",
			total, convMB, queueMB, limitMB)
	}
	return nil
}

// capacityCeilingMB 计算两个"最坏情况内存"上限(MB),只用于启动日志与容量
// 评审,不是实际分配:
//
//   - convCache: MaxConvs 是**每 Worker(每分区)**的值,乘分区数才是进程
//     总上限;每会话按 ~96B 估算(conv 结构 + map bucket/指针开销)。
//   - rawQueue: poller→worker 队列最多积压 QueueBatches 批,每批上限
//     FetchMaxPartitionBytes;同样按分区数累加。
//
// 这两个上界都远大于稳态占用(队列通常几乎空、dirty 会话远少于 MaxConvs),
// 但如果配置被调到离谱的量级,启动日志里能一眼看出来 —— 在那之前,它只
// 表现为"压测时内存慢慢涨"或"快照越来越慢"。
func capacityCeilingMB(k wire.Kafka, t wire.SequencerTuning) (convCacheMB, rawQueueMB int) {
	parts := k.PartitionCount
	if parts <= 0 {
		parts = 64 // 与 wire.Kafka.SetDefaults 的默认值一致
	}
	maxConvs := t.MaxConvs
	if maxConvs <= 0 {
		maxConvs = 1 << 20 // 与 sequencer.Config.setDefaults 一致
	}
	queue := t.QueueBatches
	if queue <= 0 {
		queue = 256
	}
	const convOverheadBytes = 96
	convCacheMB = int(int64(parts) * int64(maxConvs) * convOverheadBytes / (1 << 20))
	rawQueueMB = int(int64(parts) * int64(queue) * kafkarun.FetchMaxPartitionBytes / (1 << 20))
	return convCacheMB, rawQueueMB
}
