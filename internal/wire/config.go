// Package wire 是进程装配层:共享配置片段 + 入口服务(core / ingress)的装配。
//
// 为什么需要它:cmd/core 与 cmd/ingress 是同一个程序的两种进程边界。它们的
// 配置字段、服务注册、依赖装配几乎逐字相同 —— 抄两份的结果是「加一个服务
// 要改两处」,而且两份已经漂移过一次。把「共用的配置形状 + 共用的服务组合」
// 收在这里,两个 cmd 只保留自己独有的部分(sequencer/store/pusher 内嵌,
// 或纯入口)。
//
// 这个包会 import 各个服务包(这是它的职责),所以**只有 cmd/ 可以 import 它**。
package wire

import (
	"errors"
	"fmt"
	"time"

	appconfig "github.com/plsenp/linkx/internal/config"

	"github.com/plsenp/linkx/internal/archive"
	"github.com/plsenp/linkx/internal/caller"
)

// Kafka 是 raw / kafka-seq 的公共连接与 topic 参数。
//
// 它被匿名嵌入 EntrySettings,JSON 字段直接平铺在配置对象顶层 ——
// 与改动前的配置格式完全一致。
type Kafka struct {
	Brokers  []string `json:"kafka_brokers"`
	RawTopic string   `json:"raw_topic"`
	SeqTopic string   `json:"seq_topic"`
	// ConsumerGroup 只是 sequencer 的消费组;store/pusher 的组在各自的
	// 配置块里,必须互不相同。
	ConsumerGroup string `json:"consumer_group"`
	// InstanceID 是 sequencer 的静态成员 id(多实例必须各不相同)。
	InstanceID string `json:"instance_id"`
	// PartitionCount 必须与两个 topic 的实际分区数、migrations/0002 的
	// seed 行数一致。启动时校验。
	PartitionCount int `json:"partition_count"`
	// ProducerLingerMs 是 producer 的 linger(毫秒),用于吞吐/延迟调参。
	// nil = 默认 2ms;0 = 不 linger(逐条立即发送);>0 = 指定值。
	// 它同时作用于 ingress 写 raw 与 sequencer 写 kafka-seq 两条 produce
	// 路径 —— 两者的 ack 延迟都在几百微秒到几毫秒量级,linger 的取舍
	// 只能用同一口径的压测数据决定。
	ProducerLingerMs *int `json:"producer_linger_ms"`
}

// ProducerLinger 解析 producer_linger_ms。默认 2ms(与历史硬编码值一致)。
func (k Kafka) ProducerLinger() time.Duration {
	if k.ProducerLingerMs == nil {
		return 2 * time.Millisecond
	}
	return time.Duration(*k.ProducerLingerMs) * time.Millisecond
}

// SetDefaults 填公共默认值。调用方之后再做「这个进程需要哪些字段」的校验。
func (k *Kafka) SetDefaults() {
	if k.RawTopic == "" {
		k.RawTopic = "raw"
	}
	if k.SeqTopic == "" {
		k.SeqTopic = "kafka-seq"
	}
	if k.ConsumerGroup == "" {
		k.ConsumerGroup = "linkx-sequencer"
	}
	if k.PartitionCount <= 0 {
		k.PartitionCount = 64
	}
}

// ValidateProducer 校验「只写 raw」的进程(ingress)也需要的最小集合。
func (k Kafka) ValidateProducer() error {
	if len(k.Brokers) == 0 {
		return errors.New("kafka_brokers 不能为空")
	}
	return nil
}

// ValidateSequencer 校验定序进程需要的额外字段。
func (k Kafka) ValidateSequencer() error {
	if err := k.ValidateProducer(); err != nil {
		return err
	}
	if k.InstanceID == "" {
		// 静态成员 ID:重启后保持分区归属,避免触发 rebalance。
		// 多实例部署时必须各不相同。
		return errors.New("instance_id 不能为空")
	}
	return nil
}

// ConsumerGroup 描述一个消费者角色实际使用的消费组。Role 只用于报错措辞。
type ConsumerGroup struct {
	Role  string
	Group string
}

// ValidateConsumerGroups 校验**同一个 topic** 上的消费者组互不相同。
//
// 共用一个消费组会让两个消费者分摊该 topic 的分区:各拿一半、各缺一半,
// 而且谁都不报错 —— 表现只是"消息好像少了"。这是少数几种"配置错了就
// 静默丢数据"的问题之一,所以必须启动时挡住,不能只写在注释里。
//
// 不同 topic 之间不校验:同一组里两个成员订阅不同 topic 不会互相抢分区
// (Kafka 按 topic 分配成员的分区),硬约束只会制造莫名其妙的启动失败。
func ValidateConsumerGroups(groups ...ConsumerGroup) error {
	seen := make(map[string]ConsumerGroup, len(groups))
	for _, g := range groups {
		if g.Group == "" {
			return fmt.Errorf("消费者 %s 的消费组为空", g.Role)
		}
		if prev, ok := seen[g.Group]; ok {
			return fmt.Errorf(
				"消费者 %s 与 %s 使用了同一个消费组 %q:两者会分摊同一 topic 的分区,各缺一半且不报错",
				g.Role, prev.Role, g.Group)
		}
		seen[g.Group] = g
	}
	return nil
}

// Admin 是管理查询服务的独立监听端。字段平铺在配置顶层(admin_listen /
// admin_token),与改动前一致。
type Admin struct {
	// Listen 是管理查询服务的监听地址。空 = 不启动。独立端口是有意的
	// 网络边界:部署上应只绑内网/本机,与可能暴露公网的用户 RPC 分开。
	Listen string `json:"admin_listen"`
	// Token 是管理查询的静态密钥(gRPC metadata x-admin-token)。
	// 留空时 admin server 即使启动也拒绝所有请求(fail-closed)。
	Token string `json:"admin_token"`
}

// Enabled 表示是否启动管理查询服务。
func (a Admin) Enabled() bool { return a.Listen != "" }

// Validation 是业务校验开关。指针区分「没配」和「配了 false」:
// 忘配的部署应该落到「严格」这一侧。
type Validation struct {
	Enabled *bool `json:"enabled"`
}

// On 表示校验是否开启(默认开)。
func (v Validation) On() bool { return v.Enabled == nil || *v.Enabled }

// Redis 是在线状态存储。目前只有 pusher 读、gateway 写,两边必须指向
// 同一个实例、同一个 db、同一个 key 前缀。
type Redis struct {
	Addr     string `json:"addr"`
	Username string `json:"username"`
	Password string `json:"password"`
	DB       int    `json:"db"`
	// KeyPrefix 必须与网关一致,两边默认都是 "online:"。
	KeyPrefix string `json:"key_prefix"`
}

// SetDefaults 填 key 前缀。
func (r *Redis) SetDefaults() {
	if r.KeyPrefix == "" {
		r.KeyPrefix = "online:"
	}
}

// ColdHTTP 是冷数据下载端点。它与 gRPC 端口分开:导出对象是几 MB 的 gzip,
// 长连接的帧上限是 64KB。
type ColdHTTP struct {
	Addr string `json:"addr"`
}

// SequencerTuning 是 sequencer.Worker 的调参块。它同时被 cmd/core(内嵌
// sequencer)与 cmd/sequencer(独立定序进程)使用,所以默认值只写一份。
type SequencerTuning struct {
	DedupWindow      appconfig.Duration `json:"dedup_window"`
	SnapshotInterval appconfig.Duration `json:"snapshot_interval"`
	ShutdownTimeout  appconfig.Duration `json:"shutdown_timeout"`
	PersistTimeout   appconfig.Duration `json:"persist_timeout"`
	MaxConvs         int                `json:"max_convs"`
	QueueBatches     int                `json:"queue_batches"`
	// QueueMaxBytes 是 poller→worker 队列的字节上限(每分区),默认 256MiB。
	// queue_batches 只在「批次大小有界」时才等价于内存上界;按字节限流
	// 才是真实的上界(SQ-03)。
	QueueMaxBytes int64 `json:"queue_max_bytes"`
	// MaxPendingEntries 是每个 worker 的待持久化条目硬上限,默认 200 万。
	// 快照持续失败时内存只增不减;达到上限后消费暂停,把背压传回 Kafka。
	// 生产应按进程内存预算调小:上限 × 分区数 × ~100B 是内存上界。
	MaxPendingEntries int `json:"max_pending_entries"`
	// MaxMemoryMB 是 sequencer 缓存/队列上界的内存预算,默认 0 = 不校验。
	//
	// 队列与 conv 缓存的「最坏情况」上界 = 分区数 × (MaxConvs×96B +
	// QueueBatches×4MiB),默认值约 70GB —— 它不是实际分配,但配置被调大后
	// 只会表现为「压测时内存慢慢涨」。显式配置这个预算后,启动时上界超限
	// 直接拒绝,把问题留在部署阶段。
	MaxMemoryMB int `json:"max_memory_mb"`
	// EventDedupRetain 是事件持久去重表的保留期,默认 7 天。
	// 必须大于 outbox 的重试地平线(默认 24h),否则积压超过保留期的
	// 事件重投会拿到第二个 seq。见 migrations/0011。
	EventDedupRetain appconfig.Duration `json:"event_dedup_retain"`
}

// SetDefaults 填默认值。DeliveryTimeout 不在这里:它由 producer 的
// RecordDeliveryTimeout 决定,worker 侧会从那里推导去重窗口下界。
func (s *SequencerTuning) SetDefaults() {
	if s.DedupWindow <= 0 {
		s.DedupWindow = appconfig.Duration(5 * time.Minute)
	}
	if s.SnapshotInterval <= 0 {
		s.SnapshotInterval = appconfig.Duration(4 * time.Second)
	}
	if s.ShutdownTimeout <= 0 {
		// 必须 > persist_timeout(默认 15s):stop() 串行等每个分区的最终
		// 快照,shutdown 比 persist 还短意味着快照永远等不完。
		s.ShutdownTimeout = appconfig.Duration(20 * time.Second)
	}
	if s.PersistTimeout <= 0 {
		s.PersistTimeout = appconfig.Duration(15 * time.Second)
	}
	if s.MaxConvs <= 0 {
		s.MaxConvs = 1 << 20
	}
	if s.QueueBatches <= 0 {
		s.QueueBatches = 256
	}
	if s.QueueMaxBytes == 0 {
		s.QueueMaxBytes = 256 << 20
	}
	if s.MaxPendingEntries <= 0 {
		s.MaxPendingEntries = 2_000_000
	}
	if s.EventDedupRetain <= 0 {
		s.EventDedupRetain = appconfig.Duration(7 * 24 * time.Hour)
	}
}

// EntrySettings 是 core 与 ingress **完全相同**的那部分配置。
//
// 它被两个 cmd 的 config 匿名嵌入,JSON 形状与改动前逐字段一致:
// Kafka / Admin 的字段平铺在顶层,Redis / Validation / auth / object_store /
// cold_http 仍是嵌套对象。
type EntrySettings struct {
	// Kafka 与 Admin 匿名嵌入:它们的字段平铺在配置顶层(与旧格式一致)。
	Kafka
	Admin

	GRPCListen string `json:"grpc_listen"`
	PGDSN      string `json:"pg_dsn"`
	NATSURL    string `json:"nats_url"`
	LogLevel   string `json:"log_level"`

	SendTimeout      appconfig.Duration `json:"send_timeout"`
	OutboxInterval   appconfig.Duration `json:"outbox_interval"`
	EventSyncTimeout appconfig.Duration `json:"event_sync_timeout"`
	ShutdownTimeout  appconfig.Duration `json:"shutdown_timeout"`

	// RevokeWindow 是「发出后多久内可以撤回」,默认 2 分钟。
	// 它同时是架构边界:窗口远小于热表保留期,「撤回一条已归档的消息」
	// 才不可能发生。调大之前先想清楚导出对象要不要重做。
	RevokeWindow appconfig.Duration `json:"revoke_window"`
	// AdminRevokeWindow 是后台可撤回的时间范围,默认 90 天,必须是热表
	// 保留期的下界:归档之后热表查不到行,判定无从做起。
	AdminRevokeWindow appconfig.Duration `json:"admin_revoke_window"`

	Validation Validation `json:"validation"`
	Redis      Redis      `json:"redis"`
	// ObjectStore 是冷读配置。endpoint 为空表示这个部署不开冷读。
	ObjectStore archive.S3Config `json:"object_store"`
	ColdHTTP    ColdHTTP         `json:"cold_http"`

	// Auth 是调用方鉴权:谁能连进来、能调哪些 RPC。默认开启,
	// 没配 callers 直接启动失败。
	Auth caller.Settings `json:"auth"`
}

// SetDefaults 填两个入口进程共用的默认值,并做公共必填校验。
//
// 进程特有的校验(sequencer 的 instance_id、内嵌 pusher 的 redis/出站令牌)
// 留在各自的 cmd 里 —— 那些开关不属于「入口服务」。
func (s *EntrySettings) SetDefaults() error {
	if s.GRPCListen == "" {
		s.GRPCListen = ":9090"
	}
	if s.NATSURL == "" {
		s.NATSURL = "nats://127.0.0.1:4222"
	}
	if s.SendTimeout <= 0 {
		s.SendTimeout = appconfig.Duration(5 * time.Second)
	}
	if s.OutboxInterval <= 0 {
		s.OutboxInterval = appconfig.Duration(time.Second)
	}
	if s.EventSyncTimeout <= 0 {
		s.EventSyncTimeout = appconfig.Duration(2 * time.Second)
	}
	if s.ShutdownTimeout <= 0 {
		s.ShutdownTimeout = appconfig.Duration(15 * time.Second)
	}
	if s.RevokeWindow <= 0 {
		s.RevokeWindow = appconfig.Duration(2 * time.Minute)
	}
	if s.AdminRevokeWindow <= 0 {
		s.AdminRevokeWindow = appconfig.Duration(90 * 24 * time.Hour)
	}
	if s.LogLevel == "" {
		s.LogLevel = "info"
	}
	s.Kafka.SetDefaults()
	s.Redis.SetDefaults()

	if err := s.Auth.ValidateInbound(); err != nil {
		return err
	}
	if err := s.Kafka.ValidateProducer(); err != nil {
		return err
	}
	if s.PGDSN == "" {
		return errors.New("pg_dsn 不能为空")
	}
	return nil
}

// Runtime 把配置翻成运行期参数。
func (s EntrySettings) Runtime() EntryConfig {
	return EntryConfig{
		Listen:            s.GRPCListen,
		Admin:             s.Admin,
		NATSURL:           s.NATSURL,
		Kafka:             s.Kafka,
		Callers:           s.Auth,
		Validation:        s.Validation,
		SendTimeout:       s.SendTimeout.Std(),
		ProducerLinger:    s.Kafka.ProducerLinger(),
		OutboxInterval:    s.OutboxInterval.Std(),
		EventSyncTimeout:  s.EventSyncTimeout.Std(),
		RevokeWindow:      s.RevokeWindow.Std(),
		AdminRevokeWindow: s.AdminRevokeWindow.Std(),
		ObjectStore:       s.ObjectStore,
		ColdHTTP:          s.ColdHTTP,
	}
}
