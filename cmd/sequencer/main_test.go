package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"testing"
	"time"
)

// 用 e2e 的真实配置验证重构后 JSON 格式没变:wire.Kafka 平铺字段 +
// sequencer 调参嵌套块,以及两处默认值。
func TestE2EConfigParses(t *testing.T) {
	b, err := os.ReadFile("../../e2e/sequencer.json")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("e2e/sequencer.json 不存在")
	}
	if err != nil {
		t.Fatalf("read: %v", err)
	}

	var cfg config
	if err := json.Unmarshal(b, &cfg); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if err := cfg.setDefaults(); err != nil {
		t.Fatalf("setDefaults: %v", err)
	}

	if cfg.NATSURL != "nats://127.0.0.1:54222" || cfg.PGDSN == "" {
		t.Fatalf("nats/pg: %+v", cfg)
	}
	if len(cfg.Kafka.Brokers) != 1 || cfg.Kafka.RawTopic != "raw" ||
		cfg.Kafka.SeqTopic != "kafka-seq" || cfg.Kafka.InstanceID != "seq-1" ||
		cfg.Kafka.ConsumerGroup != "linkx-sequencer" {
		t.Fatalf("kafka: %+v", cfg.Kafka)
	}
	if cfg.Kafka.PartitionCount != 64 {
		t.Fatalf("partition_count = %d, want 64", cfg.Kafka.PartitionCount)
	}
	if cfg.SessionTimeout.Std() != 10*time.Second || cfg.ShutdownTimeout.Std() != 15*time.Second {
		t.Fatalf("timeouts: session=%v shutdown=%v", cfg.SessionTimeout, cfg.ShutdownTimeout)
	}
	if cfg.Sequencer.DedupWindow.Std() != 5*time.Minute ||
		cfg.Sequencer.SnapshotInterval.Std() != 4*time.Second ||
		cfg.Sequencer.EventDedupRetain.Std() != 7*24*time.Hour {
		t.Fatalf("sequencer: %+v", cfg.Sequencer)
	}
}
