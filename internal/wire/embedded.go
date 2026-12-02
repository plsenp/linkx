package wire

// 内嵌子系统的装配:store 消费者与 pusher。
//
// 为什么放 wire:同一段装配在两种部署形态里各出现一次 —— 形态 A 在
// cmd/core 里内嵌(core 里跑 store/pusher),形态 B 是 cmd/store、cmd/pusher
// 独立进程。两份装配曾经漂移过(已读回执 subject 只有订阅端可配、指标 help
// 文本不一致),所以这里收敛成一份,两个入口只负责把各自 JSON 形状翻译成
// 下面的运行期参数。
//
// 依赖方向:wire 已经 import 各服务包(它的职责),cmd 只 import wire。

import (
	"fmt"
	"log/slog"

	"github.com/nats-io/nats.go"
	"github.com/redis/rueidis"
	"google.golang.org/grpc"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/clients/pushclient"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/presence"
	"github.com/plsenp/linkx/internal/pusher"
	"github.com/plsenp/linkx/internal/store"
)

// StoreConsumerConfig 是内嵌/独立 store 消费者的装配参数。
type StoreConsumerConfig struct {
	Brokers []string
	Topic   string
	// Group 必须与 sequencer、pusher 的消费组不同(同一 topic 共组会分摊
	// 分区、各缺一半且不报错)。
	Group  string
	Store  *store.Store
	Logger *slog.Logger
	// Metrics 非 nil 时注册 store_stage_seconds(落库耗时)。
	Metrics *obs.Metrics
}

// NewStoreConsumer 装配落库消费者。cmd/core(内嵌)与 cmd/store(独立)共用。
func NewStoreConsumer(cfg StoreConsumerConfig) (*store.Consumer, error) {
	if cfg.Store == nil {
		return nil, fmt.Errorf("wire: store consumer 需要 store.Store")
	}
	var stages store.StageObserver
	if cfg.Metrics != nil {
		stages = StageMetrics(cfg.Metrics, "store_stage_seconds",
			"store 落库阶段耗时(insert)。")
	}
	return store.NewConsumer(store.ConsumerConfig{
		Brokers:  cfg.Brokers,
		Topic:    cfg.Topic,
		Group:    cfg.Group,
		Observer: stages,
		Logger:   cfg.Logger,
	}, cfg.Store)
}

// PusherConfig 是 pusher 运行时的装配参数。
//
// 它由 JSON 配置翻译而来,但字段形状与某个 cmd 的 JSON 无关:cmd/core 的
// pusher 配置是嵌套块、cmd/pusher 是顶层字段,两者都映射到这里同一组参数。
type PusherConfig struct {
	Brokers []string
	// Topic 是 kafka-seq。
	Topic string
	// Group 必须与 sequencer、store 的组不同。
	Group string

	// Redis 是在线状态的读端配置。pusher 只读(HVALS),不做 HEXPIRE 探针。
	Redis Redis
	// Members 是收件人来源(群成员)。单聊不查库,由 Fanout 从 conv_id 解析。
	// 调用方用 conv.NewMemberSource 包好成员缓存(或按配置关闭缓存)。
	Members conv.MemberSource
	// Fanout 是扇出调参。
	Fanout pusher.Config

	// DialOptions 是出站凭据 + 观测拦截器(pusher → 网关的 Push RPC)。
	DialOptions []grpc.DialOption
	// Receipts 非 nil 时复用这条 NATS 连接(形态 A:core 的 NATS 连接已在
	// 手里,不必再开一条);为 nil 时按 NATSURL 自建,并由 Close 关闭。
	Receipts *nats.Conn
	NATSURL  string

	Logger *slog.Logger
	// Metrics 非 nil 时注册 pusher 业务指标(形态 A/B 共用同一份定义)。
	Metrics *obs.Metrics
}

// Pusher 是一组 pusher 子系统的装配结果。Close 按"先停输入、再关连接"的
// 顺序释放:回执订阅 → kafka 消费者 → 网关连接池 → redis → 自建 NATS。
type Pusher struct {
	Fanout   *pusher.Fanout
	Consumer *pusher.Consumer

	hub     *pusher.ReceiptHub
	rdb     rueidis.Client
	pc      *pushclient.Client
	ownNATS *nats.Conn
}

// NewPusher 装配 pusher:Redis 在线状态读端、网关连接池、成员来源、
// 已读回执订阅与 kafka 消费者。
func NewPusher(cfg PusherConfig) (_ *Pusher, err error) {
	if len(cfg.Brokers) == 0 {
		return nil, fmt.Errorf("wire: pusher 需要 Kafka brokers")
	}
	if cfg.Group == "" {
		return nil, fmt.Errorf("wire: pusher 消费组不能为空")
	}
	if cfg.Members == nil {
		return nil, fmt.Errorf("wire: pusher 需要成员来源(conv.MemberSource)")
	}
	if cfg.Redis.Addr == "" {
		return nil, fmt.Errorf("wire: pusher 需要 redis.addr(不知道谁在线就不知道该推给谁)")
	}
	if cfg.NATSURL == "" && cfg.Receipts == nil {
		return nil, fmt.Errorf("wire: pusher 需要 nats_url 或已有 NATS 连接")
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	p := &Pusher{}
	defer func() {
		if err != nil {
			p.Close()
		}
	}()

	// 读端用 rueidis 的窄接口:只有 HVALS,没有订阅/缓存需求。
	p.rdb, err = rueidis.NewClient(rueidis.ClientOption{
		InitAddress: []string{cfg.Redis.Addr},
		Username:    cfg.Redis.Username,
		Password:    cfg.Redis.Password,
		SelectDB:    cfg.Redis.DB,
	})
	if err != nil {
		return nil, fmt.Errorf("wire: pusher 连接 redis %s 失败: %w", cfg.Redis.Addr, err)
	}
	reader, err := presence.NewReader(p.rdb, cfg.Redis.KeyPrefix)
	if err != nil {
		return nil, err
	}

	// 网关连接按地址池化:同一网关上的所有推送复用一条 HTTP/2 连接。
	p.pc = pushclient.New(log, cfg.DialOptions...)

	// NATS 连接要提前建:Fanout 的离线触达发布端与回执订阅共用这一条。
	// 两者的 subject 都固定(内部总线契约,不放配置)。
	if cfg.Receipts == nil {
		p.ownNATS, err = app.ConnectNATS(cfg.NATSURL, "linkx-pusher")
		if err != nil {
			return nil, err
		}
	}
	nc := cfg.Receipts
	if nc == nil {
		nc = p.ownNATS
	}

	// ---- 离线触达:发布端 ----
	// 收件人全离线时把一条轻量事件发到总线,由推送网关决定走哪个厂商通道。
	if cfg.Fanout.Offline == nil {
		cfg.Fanout.Offline = pusher.NewNATSOfflinePublisher(nc, "", log)
	}
	// 阶段耗时观测:压测只能看到端到端 push 延迟,分不出慢在哪一段。
	if cfg.Metrics != nil && cfg.Fanout.Observer == nil {
		cfg.Fanout.Observer = RegisterPusherStageMetrics(cfg.Metrics)
	}
	p.Fanout, err = pusher.NewFanout(cfg.Members, reader, p.pc, cfg.Fanout)
	if err != nil {
		return nil, err
	}
	if cfg.Metrics != nil {
		RegisterPusherMetrics(cfg.Metrics, p.Fanout.Stats)
	}

	// ---- 已读回执:订阅端 ----
	p.hub, err = pusher.NewReceiptHub(pusher.ReceiptHubConfig{
		Conn: nc, Fan: p.Fanout, Logger: log,
	})
	if err != nil {
		return nil, err
	}

	// 成员缓存实现可选接口 invalidator:rebalance 时清空。
	// 缓存关闭时 Members 是裸 Store,没有这个能力(也不需要)。
	var onRevoke func()
	if inv, ok := cfg.Members.(interface{ InvalidateAll() }); ok {
		onRevoke = inv.InvalidateAll
	}
	p.Consumer, err = pusher.NewConsumer(pusher.ConsumerConfig{
		Brokers:             cfg.Brokers,
		Topic:               cfg.Topic,
		Group:               cfg.Group,
		Fanout:              p.Fanout,
		OnPartitionsRevoked: onRevoke,
		Logger:              log,
	})
	if err != nil {
		return nil, err
	}
	return p, nil
}

// Close 按序释放。幂等,可在装配失败路径与正常关停路径各调一次。
func (p *Pusher) Close() {
	if p == nil {
		return
	}
	if p.hub != nil {
		_ = p.hub.Close()
		p.hub = nil
	}
	if p.Consumer != nil {
		p.Consumer.Close()
		p.Consumer = nil
	}
	if p.pc != nil {
		p.pc.Close()
		p.pc = nil
	}
	if p.rdb != nil {
		p.rdb.Close()
		p.rdb = nil
	}
	if p.ownNATS != nil {
		p.ownNATS.Close()
		p.ownNATS = nil
	}
}
