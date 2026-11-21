// Package natsreply 通过 NATS 把 seq 回复给 ingress。
// NATS 只是加速通道:丢了不影响正确性,客户端超时重试会命中去重并拿回原 seq。
package natsreply

import (
	"strconv"

	"github.com/nats-io/nats.go"
	seq "github.com/plsenp/linkx/internal/sequencer"
)

type Replier struct {
	nc *nats.Conn
}

func New(nc *nats.Conn) *Replier { return &Replier{nc: nc} }

// Reply 的载荷是固定格式的小 JSON:{"st":0,"seq":123,"dup":false}
// st: 0=ok, 1=invalid。手工拼接以避免每条回复的反射和分配。
func (r *Replier) Reply(subject string, rep seq.Reply) {
	if subject == "" {
		return
	}
	b := make([]byte, 0, 48)
	b = append(b, `{"st":`...)
	b = strconv.AppendInt(b, int64(rep.Status), 10)
	b = append(b, `,"seq":`...)
	b = strconv.AppendInt(b, rep.Seq, 10)
	b = append(b, `,"dup":`...)
	b = strconv.AppendBool(b, rep.Duplicate)
	b = append(b, '}')
	_ = r.nc.Publish(subject, b)
}
