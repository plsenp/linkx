package read

import (
	"log/slog"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// DefaultReceiptSubject 与 pusher 侧的默认值一致。
// 两个包各写一个常量而不是共享:它们只在装配时对一次,为这一个字符串
// 引一个公共包不值。改动时两边都要改,CHANGELOG 会记。
const DefaultReceiptSubject = "linkx.read.receipt"

// NATSPublisher 把 ReceiptPub 实现在 NATS 上。
//
// 发布是 fire-and-forget 的:nc.Publish 把消息塞进连接的写缓冲就返回,
// 连接断开期间发布**不报错**(消息进不了 broker,静默丢失)。这正是
// 回执要的语义 —— 重连后自然恢复,期间丢失的回执由客户端拉取兜底。
// 不用 JetStream:持久化一个"丢了无所谓"的通知,是用复杂度换不存在
// 的收益。
type NATSPublisher struct {
	nc      *nats.Conn
	subject string
	log     *slog.Logger
}

// NewNATSPublisher 构造发布器。subject 为空用 DefaultReceiptSubject。
func NewNATSPublisher(nc *nats.Conn, subject string, log *slog.Logger) *NATSPublisher {
	if subject == "" {
		subject = DefaultReceiptSubject
	}
	if log == nil {
		log = slog.Default()
	}
	return &NATSPublisher{nc: nc, subject: subject, log: log}
}

// Publish 实现 ReceiptPub。编码失败与发布失败都只记日志 —— 这两个失败
// 在 fire-and-forget 语义下没有别的处置方式,调用方(MarkRead)不应为它
// 失败。
func (p *NATSPublisher) Publish(receipt *readv1.ReadReceipt) {
	b, err := proto.Marshal(receipt)
	if err != nil {
		p.log.Warn("marshal read receipt failed", "conv", receipt.GetConv(), "err", err)
		return
	}
	if err := p.nc.Publish(p.subject, b); err != nil {
		p.log.Warn("publish read receipt failed", "conv", receipt.GetConv(), "err", err)
	}
}
