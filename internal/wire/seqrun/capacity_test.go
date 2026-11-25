package seqrun

import (
	"testing"

	"github.com/plsenp/linkx/internal/wire"
)

// 容量上界的公式必须钉住:它决定启动日志里的数字,而运维会拿这个数字判断
// "配置是不是离谱"。尤其是 MaxConvs —— 它是**每分区**的值,漏乘分区数会
// 把 6GB 的实际上界报成 90MB。
func TestCapacityCeilingMB(t *testing.T) {
	k := wire.Kafka{PartitionCount: 64}
	tun := wire.SequencerTuning{
		MaxConvs:     1 << 20,
		QueueBatches: 256,
	}
	convMB, queueMB := capacityCeilingMB(k, tun)

	// 64 × 1,048,576 × 96B / 1MiB = 6144
	if convMB != 6144 {
		t.Fatalf("convCacheMB = %d, want 6144", convMB)
	}
	// 64 × 256 × 4MiB / 1MiB = 65536
	if queueMB != 65536 {
		t.Fatalf("rawQueueMB = %d, want 65536", queueMB)
	}

	// 零值走默认(与各层 SetDefaults 一致),不应出现除零或 0 结果。
	k2 := wire.Kafka{}
	convMB2, queueMB2 := capacityCeilingMB(k2, wire.SequencerTuning{})
	if convMB2 != 6144 || queueMB2 != 65536 {
		t.Fatalf("defaults: conv=%d queue=%d, want 6144/65536", convMB2, queueMB2)
	}

	// 小部署:8 分区、每分区 16k 会话、队列 32 批。
	convMB3, queueMB3 := capacityCeilingMB(
		wire.Kafka{PartitionCount: 8},
		wire.SequencerTuning{MaxConvs: 16384, QueueBatches: 32},
	)
	if convMB3 != 12 || queueMB3 != 1024 {
		t.Fatalf("small: conv=%d queue=%d, want 12/1024", convMB3, queueMB3)
	}
}
