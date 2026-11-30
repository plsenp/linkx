package seqrun

import (
	"strings"
	"testing"
	"time"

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

// TestValidateMemoryCeiling 守 PL-07 的启动校验:显式给出内存预算后,
// 缓存/队列的最坏情况上界超限必须拒绝启动。
//
// 默认值算出来约 70GB,它不是实际分配;真正的价值是在部署阶段把
// 「queue_batches 调太大」这种配置挡在启动之前。
func TestValidateMemoryCeiling(t *testing.T) {
	if err := validateMemoryCeiling(6144, 65536, 0); err != nil {
		t.Fatalf("limit=0 表示不校验, got %v", err)
	}
	if err := validateMemoryCeiling(100, 200, 1024); err != nil {
		t.Fatalf("总上界 300MB <= 1024MB 应通过, got %v", err)
	}
	err := validateMemoryCeiling(6144, 65536, 1024)
	if err == nil {
		t.Fatal("总上界 71680MB > 1024MB 必须拒绝启动")
	}
	if !strings.Contains(err.Error(), "max_memory_mb") {
		t.Fatalf("err = %v, want 提到 max_memory_mb", err)
	}
}

// TestValidateTimeouts 守 SQ-06 的逐层超时关系:persist ≤ shutdown < rebalance。
func TestValidateTimeouts(t *testing.T) {
	if err := validateTimeouts(15*time.Second, 20*time.Second, 60*time.Second); err != nil {
		t.Fatalf("合法关系被拒绝: %v", err)
	}
	if err := validateTimeouts(20*time.Second, 10*time.Second, 60*time.Second); err == nil {
		t.Fatal("persist > shutdown 必须拒绝:关停时等不完最终快照")
	}
	if err := validateTimeouts(15*time.Second, 60*time.Second, 60*time.Second); err == nil {
		t.Fatal("shutdown >= rebalance 必须拒绝:rebalance 会被判超时")
	}
}
