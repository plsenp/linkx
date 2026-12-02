// Package ingress 负责把上行消息写进 raw topic,并等 sequencer 的 seq 回复。
//
// 它实现 gateway.Sender。两点设计:
//
//   - 回复通道用「一个 inbox 前缀 + 一条通配订阅 + 按请求 ID 派发」,不是每条
//     消息建一个订阅。网关是热路径,per-message Subscribe/Unsubscribe 会在
//     NATS 客户端里产生大量短命对象,压测时先炸这里。
//   - 订阅必须在 produce 之前建立。sequencer 只可能看见已提交的 raw 记录,
//     但 produce 的 ack 与 sequencer 的读取是两个独立的时钟,反过来的话
//     回复可能落在订阅生效之前。
package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/kafkawire"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Brokers []string
	Topic   string // 默认 raw
	NATSURL string // 默认 nats.DefaultURL

	// ProduceTimeout 是单条记录从发出到 broker 确认的上限。
	// 与 sequencer 的 DeliveryTimeout 无关:那是 sequencer 写 kafka-seq 的预算。
	ProduceTimeout time.Duration
	// ReplyTimeout 是 produce 成功后**等 sequencer 回复 seq** 的上限,默认 5s。
	//
	// 没有它时,Send 只等调用方的 ctx:relay 这类用进程级 ctx 的调用方会
	// 永远挂在一个丢失的回复上(sequencer 挂了就是这样),整个 outbox 停摆。
	// 它是「无法确定是否已分配 seq」的判定时限,不是失败时限 —— 超时后
	// 调用方应当重发同一个 cmid,命中去重拿回原 seq。
	ReplyTimeout time.Duration
	Logger       *slog.Logger
	// ProducerLinger 是写 raw 的 linger,默认 2ms;0 = 逐条立即发送。
	// 它决定「合并更多小批」与「单条 ack 延迟」的取舍。
	ProducerLinger time.Duration
	// Observer 观测 Send 内部阶段(produce / reply);nil = 关闭。
	Observer StageObserver
	// NATSName 是这条 NATS 连接的名字。NATS 侧按它归因到进程。
	// 空值用 "linkx-ingress"(原实现写死 "linkx-gateway",ingress 进程在
	// NATS 侧被误认成网关)。
	NATSName string
}

type Ingress struct {
	prod     *kgo.Client
	nc       *nats.Conn
	sub      *nats.Subscription
	prefix   string
	replyTmo time.Duration
	observer StageObserver // nil = 不观测
	log      *slog.Logger

	mu      sync.Mutex
	waiters map[string]chan deliver.Result

	seqID  atomic.Uint64
	closed atomic.Bool

	// natsDown 标记 NATS 是否处于断连状态。断连时回复不可能到达,继续
	// 走「produce 后等满 ReplyTimeout」只会把每条消息都拖满 5s,把一次
	// NATS 抖动放大成写路径整体不可用。
	natsDown *atomic.Bool
	// seqTimeouts 累计等 seq 回复超时的次数,供监控区分「NATS 丢回复」
	// 与「sequencer 慢」。
	seqTimeouts atomic.Int64
}

func New(cfg Config) (*Ingress, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("ingress: Brokers is required")
	}
	if cfg.Topic == "" {
		cfg.Topic = "raw"
	}
	if cfg.NATSURL == "" {
		cfg.NATSURL = nats.DefaultURL
	}
	if cfg.ProduceTimeout <= 0 {
		cfg.ProduceTimeout = 10 * time.Second
	}
	if cfg.ReplyTimeout <= 0 {
		cfg.ReplyTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	prod, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DefaultProduceTopic(cfg.Topic),
		// key = conv_id,同一会话必须落在同一分区(sequencer 的 seq 作用域是分区内的会话)。
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(cfg.ProducerLinger),
		kgo.RecordDeliveryTimeout(cfg.ProduceTimeout),
		// 内存上界:MaxBufferedRecords 只限条数,不限字节。单帧 payload
		// 上限 64KB,1 万条满载就是 640MB —— 积压时先用满内存再 OOM,
		// 而不是让 ProduceSync 阻塞形成背压。256MB 是"能扛住一次 broker
		// 抖动"与"单进程内存可控"之间的折中:超过后 produce 阻塞,调用方
		// 的 ctx 决定放弃还是继续等。
		kgo.MaxBufferedRecords(10_000),
		kgo.MaxBufferedBytes(256<<20),
	)
	if err != nil {
		return nil, fmt.Errorf("ingress: new producer: %w", err)
	}

	i := &Ingress{
		prod:     prod,
		prefix:   nats.NewInbox(),
		replyTmo: cfg.ReplyTimeout,
		observer: cfg.Observer,
		log:      cfg.Logger,
		waiters:  make(map[string]chan deliver.Result),
		natsDown: &atomic.Bool{},
	}
	// 连接状态进原子标志:Send 在 produce 之前检查它,断连时快速失败。
	// 不做「断连期间只写 raw 不等 seq」—— 调用方拿不到 seq 就没法确认,
	// 快速失败让客户端退避重试比静默拖满超时更可控。
	natsName := cfg.NATSName
	if natsName == "" {
		natsName = "linkx-ingress"
	}
	nc, err := nats.Connect(cfg.NATSURL,
		nats.Name(natsName),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, derr error) {
			i.natsDown.Store(true)
			i.log.Warn("nats disconnected: seq replies will not arrive, failing fast", "err", derr)
		}),
		nats.ReconnectHandler(func(_ *nats.Conn) {
			i.natsDown.Store(false)
			i.log.Info("nats reconnected: seq replies resume")
		}),
		nats.ClosedHandler(func(_ *nats.Conn) {
			i.natsDown.Store(true)
		}),
	)
	if err != nil {
		prod.Close()
		return nil, fmt.Errorf("ingress: connect nats: %w", err)
	}
	i.nc = nc
	// 通配订阅:所有回复都形如 <prefix>.<id>。
	sub, err := nc.Subscribe(i.prefix+".*", i.onReply)
	if err != nil {
		nc.Close()
		prod.Close()
		return nil, fmt.Errorf("ingress: subscribe replies: %w", err)
	}
	i.sub = sub
	return i, nil
}

// Send 写 raw 并等 seq。返回 error 表示「无法确定是否已分配 seq」,
// 调用方不能把它当作「一定失败」——重发同一条会命中去重。
func (i *Ingress) Send(ctx context.Context, m deliver.Outbound) (deliver.Result, error) {
	if i.closed.Load() {
		return deliver.Result{}, errors.New("ingress: closed")
	}
	// NATS 断连时回复不可能到达。此时还没 produce,确定未写:标记成
	// NotWritten 让上层回可重试错误、保持连接,而不是让每条消息等满
	// ReplyTimeout 再把网关拖进断连重连风暴。
	if i.natsDown.Load() {
		return deliver.Result{}, deliver.NotWritten(ErrNATSDisconnected)
	}
	id := strconv.FormatUint(i.seqID.Add(1), 10)
	subject := i.prefix + "." + id
	ch := make(chan deliver.Result, 1)

	i.mu.Lock()
	i.waiters[id] = ch
	i.mu.Unlock()
	defer func() {
		i.mu.Lock()
		delete(i.waiters, id)
		i.mu.Unlock()
	}()

	headers := []kgo.RecordHeader{
		{Key: kafkawire.HdrSender, Value: []byte(m.Sender)},
		{Key: kafkawire.HdrClientMsgID, Value: []byte(m.Cmid)},
		{Key: kafkawire.HdrReply, Value: []byte(subject)},
	}
	// 空值不写:sequencer 不解释 kind,但 store 要靠它区分用户消息与
	// 会话事件。省略等价于「用户消息」。
	if m.Kind != "" {
		headers = append(headers, kgo.RecordHeader{Key: kafkawire.HdrKind, Value: []byte(m.Kind)})
	}
	// device 原样带给下游(风控/多端策略);空值不写。
	if m.Device != "" {
		headers = append(headers, kgo.RecordHeader{Key: kafkawire.HdrDevice, Value: []byte(m.Device)})
	}
	// 异步链路:把当前 trace context 写进 raw header。没有活跃 span 时
	// InjectKafka 返回空(不写空 header)。
	for k, v := range obs.InjectKafka(ctx) {
		headers = append(headers, kgo.RecordHeader{Key: k, Value: []byte(v)})
	}

	rec := &kgo.Record{
		Key:     []byte(m.Conv),
		Value:   m.Body,
		Headers: headers,
	}
	produceStart := time.Now()
	if err := i.prod.ProduceSync(ctx, rec).FirstErr(); err != nil {
		return deliver.Result{}, fmt.Errorf("ingress: produce: %w", err)
	}
	if i.observer != nil {
		i.observer.Observe("produce", time.Since(produceStart))
	}

	// produce 与等回复分开计时:produce 有 broker 的 RecordDeliveryTimeout,
	// 而等回复必须有自己的上限 —— 记录可能已经进了 raw,但 sequencer 挂了/
	// NATS 丢了回复,此时不能无限等下去(否则一个丢回复就永久阻塞调用方)。
	rctx, cancel := context.WithTimeout(ctx, i.replyTmo)
	defer cancel()
	replyStart := time.Now()
	r, err := i.awaitReply(rctx, ch)
	if i.observer != nil {
		i.observer.Observe("reply", time.Since(replyStart))
	}
	if err != nil {
		// 区分「调用方取消」与「等回复超时」:前者是关停/调用方放弃,
		// 后者是要让调用方知道「消息可能已进 raw,重发要带同一个 cmid」。
		if ctx.Err() != nil {
			return deliver.Result{}, ctx.Err()
		}
		i.seqTimeouts.Add(1)
		return deliver.Result{}, fmt.Errorf("%w (reply timeout %s): %v", ErrReplyTimeout, i.replyTmo, err)
	}
	return r, nil
}

// ErrNATSDisconnected 表示 NATS 当前不可用:回复通道断了,Send 在 produce
// 之前快速失败。它被标记为「确定未写」(deliver.NotWritten),重发安全。
var ErrNATSDisconnected = errors.New("ingress: nats disconnected")

// StageObserver 观测 Send 内部阶段耗时。接口放本包,不让埋点引入指标依赖。
type StageObserver interface {
	Observe(stage string, d time.Duration)
}

// Stats 返回等 seq 超时累计次数与 NATS 连接状态,供监控采集。
func (i *Ingress) Stats() (seqTimeouts int64, natsUp bool) {
	return i.seqTimeouts.Load(), !i.natsDown.Load()
}

// ErrReplyTimeout 表示 produce 成功了,但在 ReplyTimeout 内没有等到 seq 回复。
//
// 它**不表示发送失败**:记录可能已经在 raw 里、甚至已经拿到 seq,只是回复
// 没回来。调用方必须重发同一个 cmid —— sequencer 按 cmid 去重,重发不会
// 产生第二条消息。
var ErrReplyTimeout = errors.New("ingress: seq reply timeout")

// awaitReply 只做等待,便于在没有 Kafka/NATS 的单测里钉住超时行为。
func (i *Ingress) awaitReply(ctx context.Context, ch <-chan deliver.Result) (deliver.Result, error) {
	select {
	case r := <-ch:
		return r, nil
	case <-ctx.Done():
		return deliver.Result{}, ctx.Err()
	}
}

// onReply 在 NATS 订阅 goroutine 里串行执行。
func (i *Ingress) onReply(msg *nats.Msg) {
	id := strings.TrimPrefix(msg.Subject, i.prefix+".")
	if id == msg.Subject {
		return // 不认识的 subject(理论上不会,通配已经限制了)
	}
	i.mu.Lock()
	ch := i.waiters[id]
	i.mu.Unlock()
	if ch == nil {
		return // 已超时的迟到回复,丢弃
	}

	var r wireReply
	if err := json.Unmarshal(msg.Data, &r); err != nil {
		i.log.Warn("bad reply payload", "subject", msg.Subject, "err", err)
		return
	}
	res := deliver.Result{Seq: r.Seq, Dup: r.Dup, Invalid: r.Status != 0}
	select {
	case ch <- res:
	default: // 已有一份结果,不可能但别阻塞 NATS 回调
	}
}

// wireReply 对应 sequencer/adapter/natsreply 的线上格式。
type wireReply struct {
	Status int   `json:"st"` // 0=ok 1=invalid
	Seq    int64 `json:"seq"`
	Dup    bool  `json:"dup"`
}

// Close 停止接单并关闭连接。在途请求由调用方的 ctx 负责收尾:
// 这里不主动关闭 waiter channel,否则 Send 会把零值当成成功。
func (i *Ingress) Close() {
	if !i.closed.CompareAndSwap(false, true) {
		return
	}
	if i.sub != nil {
		_ = i.sub.Drain()
	}
	if i.nc != nil {
		i.nc.Close()
	}
	i.prod.Close()
}
