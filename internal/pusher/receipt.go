package pusher

import (
	"context"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/seqmsg"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// DefaultReceiptSubject 是已读回执事件的 NATS subject。
const DefaultReceiptSubject = "linkx.read.receipt"

// ReceiptHub 订阅 read 服务发布的已读回执事件,把它们推进推送管线。
//
// 为什么是 NATS 而不是 conv_outbox → raw → sequencer 这条消息链:
// 那条链上的每条记录都会分配 seq,而已读回执**不占 seq** 是既定原则
// (见 deliver.KindReadReceipt)—— 已读上报的频率足以把消息 seq 打爆,
// 历史里也全是回执。它同时是 fire-and-forget 的:丢了由客户端 GetReads
// 拉取兜底,下一次 MarkRead 的位置只会更大,旧通知没有重放价值。
//
// 订阅回调是串行派发的(NATS Go client 的行为)。回执的处理含 presence
// 查询与网关推送,慢于纯转发 —— 积压时 NATS 的 pending limit(默认
// 65536 条)会**丢最旧的**。这符合语义:回执本来就 at-most-once,被丢
// 的是最不可能再有用的旧位置。不需要为此加并发池。
type ReceiptHub struct {
	sub *nats.Subscription
	fan *Fanout
	log *slog.Logger
}

// ReceiptHubConfig 是 ReceiptHub 的依赖。
type ReceiptHubConfig struct {
	Conn *nats.Conn
	Fan  *Fanout
	// Subject 默认 linkx.read.receipt。
	Subject string
	Logger  *slog.Logger
}

// NewReceiptHub 建订阅。返回的 Hub 需要 Run?不需要 —— 回调在 NATS 的
// 内部 goroutine 里派发,订阅成功即开始工作,Close 由 conn 的生命周期管。
func NewReceiptHub(cfg ReceiptHubConfig) (*ReceiptHub, error) {
	if cfg.Conn == nil {
		return nil, errReceiptConn
	}
	if cfg.Fan == nil {
		return nil, errReceiptFan
	}
	if cfg.Subject == "" {
		cfg.Subject = DefaultReceiptSubject
	}
	if cfg.Logger == nil {
		cfg.Logger = cfg.Fan.log
	}

	hub := &ReceiptHub{fan: cfg.Fan, log: cfg.Logger}
	sub, err := cfg.Conn.Subscribe(cfg.Subject, func(msg *nats.Msg) {
		hub.handle(msg.Data)
	})
	if err != nil {
		return nil, err
	}
	hub.sub = sub
	return hub, nil
}

// Close 取消订阅。conn 本身由调用方关。
func (h *ReceiptHub) Close() error {
	if h.sub == nil {
		return nil
	}
	return h.sub.Unsubscribe()
}

// handle 解一条事件并推进推送管线。解析失败静默丢弃:事件是即发即弃的,
// 一条畸形事件没有重试的价值(发布端 marshal 的是定型 proto,畸形只可能
// 来自版本错配 —— 重发同一条还是畸形)。
func (h *ReceiptHub) handle(data []byte) {
	var rc readv1.ReadReceipt
	if err := proto.Unmarshal(data, &rc); err != nil {
		h.log.Warn("dropping malformed read receipt", "err", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := h.fan.DeliverReadReceipt(ctx, &rc); err != nil {
		// 收件人算不出来以外的一切失败已在 pushAll 里计数;这里只剩
		// 「conv 解析不了」与「presence 查询失败」。前者不该发生(发布端
		// 已过滤),后者是抖动 —— 都只记日志,不重试。
		h.log.Info("read receipt not delivered", "conv", rc.GetConv(), "uid", rc.GetUid(), "err", err)
	}
}

// DeliverReadReceipt 把一条回执推给单聊的另一方。
//
// 收件人解析:conv_id 就是 p:<a>:<b>,reader 是其中之一,对方收。这里
// 再次 ParsePair 是**故意的重复**:发布端过滤「是不是单聊」是为了省带宽,
// 这里解析「对方是谁」是为了拿到 uid —— 同一个函数两个用途,不是两份
// 逻辑。发布端既然已经过滤,这里失败只可能是 bug,返回错误让上层记日志。
//
// routes 为空(对方离线)是常态,静默返回:离线方的"对方已读"由它在
// 下次上线时 GetReads 拉取,不需要为它排队。
func (f *Fanout) DeliverReadReceipt(ctx context.Context, rc *readv1.ReadReceipt) error {
	a, b, ok := conv.ParsePair(rc.GetConv())
	if !ok {
		return errNotPair
	}
	reader := rc.GetUid()
	other := b
	if reader == b {
		other = a
	} else if reader != a {
		// reader 既不是 a 也不是 b:发布端只发单聊,这不该发生。
		// 防御到底,不推给任何人。
		return errNotPair
	}

	rctx, cancel := context.WithTimeout(ctx, f.cfg.RouteTimeout)
	defer cancel()
	routes, err := f.routes(rctx, []int64{other})
	if err != nil {
		return err
	}
	if len(routes) == 0 {
		return nil
	}

	body, err := proto.Marshal(rc)
	if err != nil {
		return err
	}
	m := seqmsg.Message{
		Conv:   rc.GetConv(),
		Seq:    0, // 回执不占 seq;客户端按 kind 分支,不看序号
		Sender: reader,
		Kind:   deliver.KindReadReceipt,
		Body:   body,
	}
	f.pushAll(ctx, m, routes)
	return nil
}

var (
	errReceiptConn = errBasic("pusher: ReceiptHub 需要 NATS 连接")
	errReceiptFan  = errBasic("pusher: ReceiptHub 需要 Fanout")
	errNotPair     = errBasic("pusher: read receipt conv 不是单聊对")
)

type errBasic string

func (e errBasic) Error() string { return string(e) }
