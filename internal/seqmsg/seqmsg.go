// Package seqmsg 解析 kafka-seq 的记录。
//
// 它是一个纯数据包:定义「一条已定序的消息长什么样」,以及从 kafka 记录里
// 取出它的规则。store 和 pusher 消费同一个 topic、需要同一套字段,解析逻辑
// 放在各自包里就会变成两份 —— 而 header 约定一改就是两处各改一遍、漏一处
// 不报错只丢字段。
//
// 不放进 sequencer 包:那个包刻意只依赖标准库(与零依赖的 kafkawire),
// 好让崩溃重放、僵尸隔离这类关键性质能用内存 fake 单测;kgo 的依赖不该
// 渗进去。记录头常量本身在 internal/kafkawire,这里只做解析。
package seqmsg

import (
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"

	"github.com/plsenp/linkx/internal/kafkawire"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Message 是一条已定序的消息。
//
// Kind 为空表示用户消息;deliver.KindConvEvent 表示会话状态事件,此时
// Body 是 linkx.conv.v1.ConvEvent,消费方不解析它。
type Message struct {
	Conv      string
	Seq       int64
	Sender    int64
	Kind      string
	Body      []byte
	Ts        int64
	RawOffset int64
	// TraceParent 是 W3C traceparent(来自 raw/seq record header)。
	// store/pusher 用它把消费端 span 挂回生产端(OB-01)。
	TraceParent string
	// Device 是发送端设备标识(如 "ios"/"web"),空=未知。
	// 它只用于风控/多端策略这类下游判断,不落库(conv_msg 没有 device 列):
	// 落库会让每条消息多一个几乎不查的列,而需要时从 Kafka header 里拿。
	Device string
}

// Parse 从 kafka-seq 的记录里取出消息。
//
// 缺 seq 或 seq <= 0 的记录直接判为畸形:seq 是消息身份的一半,没有它
// 下游既不能排序也不能去重。sender 允许为 0(系统消息),但 header 必须
// 存在 —— 缺失说明上游漏写了,区分「没发」和「发了空」要靠它。
func Parse(r *kgo.Record) (Message, error) {
	m := Message{
		Conv: string(r.Key),
		Body: r.Value,
		Ts:   r.Timestamp.UnixMilli(),
	}
	if m.Conv == "" {
		return Message{}, errors.New("empty key (conv_id)")
	}

	var haveSeq, haveSender bool
	for _, h := range r.Headers {
		switch h.Key {
		case kafkawire.HdrSeq:
			if len(h.Value) != 8 {
				return Message{}, fmt.Errorf("seq header is %d bytes, want 8", len(h.Value))
			}
			m.Seq = int64(binary.BigEndian.Uint64(h.Value))
			haveSeq = true
		case kafkawire.HdrSender:
			uid, err := strconv.ParseInt(string(h.Value), 10, 64)
			if err != nil {
				return Message{}, fmt.Errorf("sender header %q: %w", h.Value, err)
			}
			m.Sender = uid
			haveSender = true
		case kafkawire.HdrKind:
			m.Kind = string(h.Value)
		case kafkawire.HdrDevice:
			m.Device = string(h.Value)
		case kafkawire.HdrTraceParent:
			m.TraceParent = string(h.Value)
		case kafkawire.HdrRawOffset:
			if len(h.Value) == 8 {
				m.RawOffset = int64(binary.BigEndian.Uint64(h.Value))
			}
		}
	}
	if !haveSeq || m.Seq <= 0 {
		return Message{}, errors.New("missing or non-positive seq header")
	}
	if !haveSender {
		return Message{}, errors.New("missing sender header")
	}
	return m, nil
}
