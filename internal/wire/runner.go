package wire

import (
	"log/slog"
	"time"

	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/plsenp/linkx/internal/sequencer/adapter/kafkarun"
)

// WorkerConfig 把调参块翻成 sequencer.Worker 的配置。
//
// DeliveryTimeout 故意不在这里:它由 kafkarun 的 producer 决定,worker 侧会
// 从这里推导去重窗口下界(见 kafkarun.NewRunner)。
func (s SequencerTuning) WorkerConfig(log *slog.Logger) seq.Config {
	return seq.Config{
		DedupWindow:      s.DedupWindow.Std(),
		SnapshotInterval: s.SnapshotInterval.Std(),
		ShutdownTimeout:  s.ShutdownTimeout.Std(),
		PersistTimeout:   s.PersistTimeout.Std(),
		MaxConvs:         s.MaxConvs,
		QueueBatches:     s.QueueBatches,
		EventDedupRetain: s.EventDedupRetain.Std(),
		Logger:           log,
	}
}

// NewRunner 把完全相同的 kafkarun 装配收在一处:cmd/core(内嵌 sequencer)
// 与 cmd/sequencer(独立进程)都调它。两份配置曾经漂移过(一边忘了
// Partitions),这类字段映射没有理由各写一遍。
func NewRunner(
	k Kafka,
	t SequencerTuning,
	sessionTimeout time.Duration,
	st seq.Store,
	rep seq.Replier,
	log *slog.Logger,
) (*kafkarun.Runner, error) {
	return kafkarun.NewRunner(kafkarun.Config{
		Brokers:        k.Brokers,
		Group:          k.ConsumerGroup,
		InstanceID:     k.InstanceID,
		RawTopic:       k.RawTopic,
		SeqTopic:       k.SeqTopic,
		Partitions:     k.PartitionCount,
		SessionTimeout: sessionTimeout,
		Worker:         t.WorkerConfig(log),
	}, st, rep, log)
}
