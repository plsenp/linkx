package wire

import (
	"encoding/json"
	"testing"
	"time"

	appconfig "github.com/plsenp/linkx/internal/config"
)

// 这个测试守的是**配置格式的向后兼容**:EntrySettings 被两个 cmd 匿名嵌入,
// Kafka/Admin 的字段必须仍然平铺在顶层,Redis/Validation/auth/object_store/
// cold_http 必须仍然是嵌套对象 —— 否则线上已有的 *.json 会静默解析成零值。
//
// 内嵌结构体的 JSON 提升是 encoding/json 的行为,不是编译器保证的;
// 改字段布局(比如把 Kafka 从匿名改成命名)时这个测试会失败。
func TestEntrySettingsJSONShape(t *testing.T) {
	const raw = `{
	  "grpc_listen": ":9191",
	  "admin_listen": "127.0.0.1:9291",
	  "admin_token": "tk",
	  "pg_dsn": "postgres://x",
	  "nats_url": "nats://y",
	  "kafka_brokers": ["b1:9092", "b2:9092"],
	  "raw_topic": "raw2",
	  "seq_topic": "seq2",
	  "consumer_group": "g2",
	  "instance_id": "i2",
	  "partition_count": 32,
	  "send_timeout": "7s",
	  "outbox_interval": "3s",
	  "event_sync_timeout": "4s",
	  "shutdown_timeout": "20s",
	  "revoke_window": "9m",
	  "admin_revoke_window": "48h",
	  "log_level": "debug",
	  "redis": {"addr": "r:6379", "username": "u", "password": "p", "db": 3},
	  "validation": {"enabled": false},
	  "object_store": {"endpoint": "s3:9000", "bucket": "b", "prefix": "v1"},
	  "cold_http": {"addr": ":9097"},
	  "auth": {"enabled": false, "self": {"name": "n", "token": "t"}}
	}`

	var settings EntrySettings
	if err := json.Unmarshal([]byte(raw), &settings); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	// 平铺字段(来自匿名嵌入的 Kafka / Admin)。
	if settings.GRPCListen != ":9191" || settings.Admin.Listen != "127.0.0.1:9291" {
		t.Fatalf("grpc/admin not flattened: %+v", settings)
	}
	if len(settings.Kafka.Brokers) != 2 || settings.Kafka.RawTopic != "raw2" ||
		settings.Kafka.SeqTopic != "seq2" || settings.Kafka.InstanceID != "i2" ||
		settings.Kafka.PartitionCount != 32 {
		t.Fatalf("kafka fields not flattened: %+v", settings.Kafka)
	}
	if settings.SendTimeout.Std() != 7*time.Second || settings.AdminRevokeWindow.Std() != 48*time.Hour {
		t.Fatalf("durations not decoded: %+v", settings)
	}

	// 嵌套对象。
	if settings.Redis.Addr != "r:6379" || settings.Redis.DB != 3 {
		t.Fatalf("redis nested block: %+v", settings.Redis)
	}
	if settings.Validation.On() {
		t.Fatal("validation.enabled=false 应关闭校验")
	}
	if settings.ObjectStore.Endpoint != "s3:9000" || settings.ObjectStore.Prefix != "v1" {
		t.Fatalf("object_store nested block: %+v", settings.ObjectStore)
	}
	if settings.ColdHTTP.Addr != ":9097" {
		t.Fatalf("cold_http nested block: %+v", settings.ColdHTTP)
	}
	if settings.Auth.Self.Name != "n" {
		t.Fatalf("auth nested block: %+v", settings.Auth)
	}

	// 未配的 key_prefix 走默认;配置里显式配了就不覆盖。
	if settings.Redis.KeyPrefix != "" {
		t.Fatalf("key_prefix = %q, want empty before defaults", settings.Redis.KeyPrefix)
	}
	if err := settings.SetDefaults(); err != nil {
		t.Fatalf("set defaults: %v", err)
	}
	if settings.Redis.KeyPrefix != "online:" {
		t.Fatalf("key_prefix default = %q, want online:", settings.Redis.KeyPrefix)
	}

	// Runtime 只做类型转换,值必须原样带过去。
	rt := settings.Runtime()
	if rt.Listen != ":9191" || rt.SendTimeout != 7*time.Second ||
		rt.Admin.Listen != "127.0.0.1:9291" || rt.ObjectStore.Bucket != "b" {
		t.Fatalf("runtime = %+v", rt)
	}
}

// 默认值必须与抽 wire 之前逐字段一致:这是行为不变的证据。
func TestEntrySettingsDefaults(t *testing.T) {
	var s EntrySettings
	s.PGDSN = "postgres://x"
	s.Kafka.Brokers = []string{"b"}
	off := false
	s.Auth.Enabled = &off // 单测不需要真实调用方表
	if err := s.SetDefaults(); err != nil {
		t.Fatalf("set defaults: %v", err)
	}

	checks := []struct {
		name string
		got  any
		want any
	}{
		{"grpc", s.GRPCListen, ":9090"},
		{"nats", s.NATSURL, "nats://127.0.0.1:4222"},
		{"raw", s.Kafka.RawTopic, "raw"},
		{"seq", s.Kafka.SeqTopic, "kafka-seq"},
		{"group", s.Kafka.ConsumerGroup, "linkx-sequencer"},
		{"partitions", s.Kafka.PartitionCount, 64},
		{"send", s.SendTimeout.Std(), 5 * time.Second},
		{"outbox", s.OutboxInterval.Std(), time.Second},
		{"event_sync", s.EventSyncTimeout.Std(), 2 * time.Second},
		{"shutdown", s.ShutdownTimeout.Std(), 15 * time.Second},
		{"revoke", s.RevokeWindow.Std(), 2 * time.Minute},
		{"admin_revoke", s.AdminRevokeWindow.Std(), 90 * 24 * time.Hour},
		{"log", s.LogLevel, "info"},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if !s.Validation.On() {
		t.Error("validation 默认应开启")
	}
	if s.Admin.Enabled() {
		t.Error("admin 未配置时不应启用")
	}
}

func TestEntrySettingsRequiresCoreFields(t *testing.T) {
	var s EntrySettings
	off := false
	s.Auth.Enabled = &off
	if err := s.SetDefaults(); err == nil {
		t.Fatal("缺 pg_dsn / kafka_brokers 应报错")
	}

	s.PGDSN = "postgres://x"
	if err := s.SetDefaults(); err == nil {
		t.Fatal("缺 kafka_brokers 应报错")
	}

	s.Kafka.Brokers = []string{"b"}
	if err := s.SetDefaults(); err != nil {
		t.Fatalf("set defaults: %v", err)
	}
}

func TestKafkaValidateSequencer(t *testing.T) {
	k := Kafka{Brokers: []string{"b"}}
	if err := k.ValidateProducer(); err != nil {
		t.Fatalf("producer validate: %v", err)
	}
	if err := k.ValidateSequencer(); err == nil {
		t.Fatal("缺 instance_id 应报错")
	}
	k.InstanceID = "i"
	if err := k.ValidateSequencer(); err != nil {
		t.Fatalf("sequencer validate: %v", err)
	}
}

func TestSequencerTuningDefaults(t *testing.T) {
	var s SequencerTuning
	s.SetDefaults()
	checks := []struct {
		name string
		got  any
		want any
	}{
		{"dedup", s.DedupWindow.Std(), 5 * time.Minute},
		{"snapshot", s.SnapshotInterval.Std(), 4 * time.Second},
		// shutdown 必须 > persist(15s):stop() 串行等每个分区的最终快照,
		// 反过来的话关停永远等不完((SQ-06 的 validateTimeouts 也守着)。
		{"shutdown", s.ShutdownTimeout.Std(), 20 * time.Second},
		{"persist", s.PersistTimeout.Std(), 15 * time.Second},
		{"queue_max_bytes", s.QueueMaxBytes, int64(256 << 20)},
		{"max_pending_entries", s.MaxPendingEntries, 2_000_000},
		{"max_convs", s.MaxConvs, 1 << 20},
		{"queue_batches", s.QueueBatches, 256},
		{"event_dedup_retain", s.EventDedupRetain.Std(), 7 * 24 * time.Hour},
	}
	for _, c := range checks {
		if c.got != c.want {
			t.Errorf("%s = %v, want %v", c.name, c.got, c.want)
		}
	}
	if got := appconfig.Duration(s.EventDedupRetain); got <= 0 {
		t.Errorf("event_dedup_retain = %v", got)
	}
}

// 消费组撞名是"配置错了就静默丢数据"的一类问题:两个消费者分摊同一 topic
// 的分区,各缺一半、谁都不报错。这里钉住启动期校验。
func TestValidateConsumerGroups(t *testing.T) {
	if err := ValidateConsumerGroups(
		ConsumerGroup{Role: "store", Group: "linkx-store"},
		ConsumerGroup{Role: "pusher", Group: "linkx-pusher"},
	); err != nil {
		t.Fatalf("不同组应通过,得到 %v", err)
	}
	if err := ValidateConsumerGroups(
		ConsumerGroup{Role: "store", Group: "linkx-pusher"},
		ConsumerGroup{Role: "pusher", Group: "linkx-pusher"},
	); err == nil {
		t.Fatal("同组必须在启动时报错,而不是分摊分区后静默丢数据")
	}
	if err := ValidateConsumerGroups(ConsumerGroup{Role: "store", Group: ""}); err == nil {
		t.Fatal("空消费组应报错")
	}
}
