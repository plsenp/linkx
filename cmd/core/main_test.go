package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"testing"
	"time"
)

// 用 e2e 的真实配置验证重构后 JSON 格式没变。
//
// 这是「抽 wire 不改配置形状」的证据:如果 EntrySettings 的嵌入方式写错
// (比如 Kafka 不再匿名嵌入),这个测试会在解析后就发现字段是零值。
func TestE2EConfigParses(t *testing.T) {
	b, err := os.ReadFile("../../e2e/core.json")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("e2e/core.json 不存在")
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

	// 公共配置(EntrySettings,与 cmd/ingress 共用)。
	if cfg.GRPCListen != ":9090" || cfg.Admin.Listen != "127.0.0.1:9290" {
		t.Fatalf("grpc/admin: %+v", cfg.EntrySettings)
	}
	if len(cfg.Kafka.Brokers) != 1 || cfg.Kafka.RawTopic != "raw" ||
		cfg.Kafka.SeqTopic != "kafka-seq" || cfg.Kafka.ConsumerGroup != "linkx-sequencer" ||
		cfg.Kafka.InstanceID != "core-1" {
		t.Fatalf("kafka: %+v", cfg.Kafka)
	}
	if cfg.Kafka.PartitionCount != 64 { // 配置未写,走默认
		t.Fatalf("partition_count = %d, want 64", cfg.Kafka.PartitionCount)
	}
	if cfg.Redis.Addr != "127.0.0.1:56379" || cfg.Redis.KeyPrefix != "online:" {
		t.Fatalf("redis: %+v", cfg.Redis)
	}
	if !cfg.Validation.On() {
		t.Fatal("validation 应为开")
	}
	if cfg.ObjectStore.Bucket != "linkx-cold" || cfg.ColdHTTP.Addr != "127.0.0.1:9095" {
		t.Fatalf("cold: %+v / %+v", cfg.ObjectStore, cfg.ColdHTTP)
	}
	if cfg.Auth.Self.Name != "pusher" || cfg.Auth.Self.Token != "tk-pusher" {
		t.Fatalf("auth.self: %+v", cfg.Auth.Self)
	}
	if cfg.SendTimeout.Std() != 5*time.Second || cfg.AdminRevokeWindow.Std() != 90*24*time.Hour {
		t.Fatalf("durations: send=%v admin_revoke=%v", cfg.SendTimeout, cfg.AdminRevokeWindow)
	}

	// core 特有配置。
	if cfg.SessionTimeout.Std() != 10*time.Second {
		t.Fatalf("session_timeout = %v", cfg.SessionTimeout)
	}
	if cfg.Sequencer.DedupWindow.Std() != 5*time.Minute ||
		cfg.Sequencer.EventDedupRetain.Std() != 7*24*time.Hour {
		t.Fatalf("sequencer: %+v", cfg.Sequencer)
	}
	if !cfg.storeOn() || cfg.storeGroup() != "linkx-store" {
		t.Fatalf("store: on=%v group=%q", cfg.storeOn(), cfg.storeGroup())
	}
	if !cfg.pusherOn() || cfg.pusherGroup() != "linkx-pusher" {
		t.Fatalf("pusher: on=%v group=%q", cfg.pusherOn(), cfg.pusherGroup())
	}
	if cfg.Pusher.MemberCache.TTL.Std() != 30*time.Second || cfg.Pusher.LookupBatch != 500 {
		t.Fatalf("pusher: %+v", cfg.Pusher)
	}
}
