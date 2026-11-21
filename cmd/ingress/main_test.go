package main

import (
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"testing"
	"time"
)

// 用 e2e 的真实配置验证重构后 JSON 格式没变(与 cmd/core 同一套
// wire.EntrySettings,但本进程没有内嵌子系统配置)。
func TestE2EConfigParses(t *testing.T) {
	b, err := os.ReadFile("../../e2e/ingress.json")
	if errors.Is(err, fs.ErrNotExist) {
		t.Skip("e2e/ingress.json 不存在")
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

	if cfg.GRPCListen != ":9090" || cfg.Admin.Listen != "127.0.0.1:9290" ||
		cfg.Admin.Token != "e2e-admin-secret" {
		t.Fatalf("grpc/admin: %+v", cfg.EntrySettings)
	}
	if len(cfg.Kafka.Brokers) != 1 || cfg.Kafka.RawTopic != "raw" {
		t.Fatalf("kafka: %+v", cfg.Kafka)
	}
	// ingress 配置里没有 seq/instance/partition_count,走公共默认值(未使用)。
	if cfg.Kafka.SeqTopic != "kafka-seq" || cfg.Kafka.PartitionCount != 64 {
		t.Fatalf("kafka defaults: %+v", cfg.Kafka)
	}
	if !cfg.Validation.On() {
		t.Fatal("validation 应为开")
	}
	if cfg.ObjectStore.Endpoint != "127.0.0.1:58333" || cfg.ColdHTTP.Addr != "127.0.0.1:9095" {
		t.Fatalf("cold: %+v / %+v", cfg.ObjectStore, cfg.ColdHTTP)
	}
	if cfg.SendTimeout.Std() != 5*time.Second || cfg.OutboxInterval.Std() != time.Second {
		t.Fatalf("timeouts: send=%v outbox=%v", cfg.SendTimeout, cfg.OutboxInterval)
	}
	if c, ok := cfg.Auth.Callers["gateway"]; !ok || c.Token != "tk-gateway" {
		t.Fatal("auth.callers.gateway 未解析出来")
	}
}
