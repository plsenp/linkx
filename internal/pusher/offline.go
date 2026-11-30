// 离线触达:收件人不在线时,把一条轻量事件发到消息总线,由推送网关
// 决定怎么走 APNs / FCM / 厂商通道。
//
// 三条边界:
//
//   - linkx 不发推送,只发事件。厂商 token、静默时段、合并窗口都在推送
//     网关,linkx 不接任何厂商 SDK;
//   - 只对用户消息发。conv_event / revoke / read 不产生通知 —— 用户不需要
//     被"你被踢出群"以外的系统事件吵醒,而撤回更不该推送;
//   - 事件不含正文全文(preview 是摘要),隐私边界在协议里。
//
// 事件是 fire-and-forget:丢了不补。消息本身在会话流里,客户端上线后自然
// 拉到;推送只是"提醒",不是投递通道。
package pusher

import (
	"log/slog"
	"sync/atomic"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/seqmsg"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
	offlinev1 "github.com/plsenp/linkx/proto/linkx/offline/v1"
)

// OfflineSubject 是离线触达事件的 NATS subject。
//
// 与 deliver.ReceiptSubject 一样是跨进程契约(linkx 发布、推送网关订阅),
// 所以只在这里定义一次,不通过配置暴露。
const OfflineSubject = "linkx.push.offline"

// previewMaxRunes 是摘要的最大字符数。按 rune 截断,不切坏中文。
const previewMaxRunes = 40

// OfflinePublisher 发布一条离线触达事件。实现必须是非阻塞/尽力而为的:
// 触达失败不能影响消息投递(投递是主链路,通知是旁路)。
type OfflinePublisher interface {
	Publish(ev *offlinev1.OfflineEvent)
}

// NATSOfflinePublisher 把事件发到 NATS。发布失败只记日志 —— fire-and-forget。
type NATSOfflinePublisher struct {
	nc      *nats.Conn
	subject string
	log     *slog.Logger

	// 失败计数只用于采样日志:NATS 断开时每个离线收件人都会失败一次,
	// 万人群一条消息就是上万条 Warn —— 逐条打日志会把真正有用的信号淹掉。
	failed atomic.Int64
}

// NewNATSOfflinePublisher 构造发布器。subject 为空时用 OfflineSubject。
func NewNATSOfflinePublisher(nc *nats.Conn, subject string, log *slog.Logger) *NATSOfflinePublisher {
	if subject == "" {
		subject = OfflineSubject
	}
	if log == nil {
		log = slog.Default()
	}
	return &NATSOfflinePublisher{nc: nc, subject: subject, log: log}
}

func (p *NATSOfflinePublisher) Publish(ev *offlinev1.OfflineEvent) {
	b, err := proto.Marshal(ev)
	if err != nil {
		p.log.Warn("marshal offline event failed", "conv", ev.GetConv(), "uid", ev.GetUid(), "err", err)
		return
	}
	if err := p.nc.Publish(p.subject, b); err != nil {
		// 采样:1/1024 或前 1000 次打日志,总数仍可从计数看出。
		if n := p.failed.Add(1); n <= 1000 || n%1024 == 0 {
			p.log.Warn("publish offline event failed",
				"conv", ev.GetConv(), "uid", ev.GetUid(), "total_failed", n, "err", err)
		}
	}
}

// Preview 把消息正文折成会话列表摘要,并返回正文里的 @ 列表。
//
// 只解属于「通知关切」的字段:文本取前 40 个字符;图片/文件/语音/视频等
// 只给类型占位。解不出来(空 body、未知类型、畸形 protobuf)一律 "[消息]"
// —— 通知里宁可少信息,也不能把半截字节或空字符串推给用户。
func Preview(body []byte) (text string, mentions []int64) {
	if len(body) == 0 {
		return "[消息]", nil
	}
	var c msgv1.Content
	if err := proto.Unmarshal(body, &c); err != nil {
		return "[消息]", nil
	}
	switch b := c.GetBody().(type) {
	case *msgv1.Content_Text:
		t := b.Text.GetText()
		mentions = b.Text.GetMention()
		if t == "" {
			return "[消息]", mentions
		}
		return truncateRunes(t, previewMaxRunes), mentions
	case *msgv1.Content_Image:
		return "[图片]", nil
	case *msgv1.Content_File:
		if name := b.File.GetName(); name != "" {
			return "[文件] " + truncateRunes(name, previewMaxRunes), nil
		}
		return "[文件]", nil
	case *msgv1.Content_Audio:
		return "[语音]", nil
	case *msgv1.Content_Video:
		return "[视频]", nil
	case *msgv1.Content_Location:
		return "[位置]", nil
	case *msgv1.Content_Card:
		if title := b.Card.GetTitle(); title != "" {
			return truncateRunes(title, previewMaxRunes), nil
		}
		return "[卡片]", nil
	case *msgv1.Content_Call:
		return "[通话]", nil
	default:
		// Custom 与未来新增的类型:不解释内容,只给占位。
		return "[消息]", nil
	}
}

func truncateRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "…"
}

// notifyOffline 给一批离线的收件人发触达事件。
//
// 只有普通用户消息(m.Kind == "")才发:conv_event/revoke 是状态变更,
// read 是动作通知,都不该产生系统通知。
//
// 每个收件人单独一条事件:mention 是「这条消息 @ 了我」,对不同的人
// 结论不同(文本 @ 的是具体 uid)。
func (f *Fanout) notifyOffline(m seqmsg.Message, offline []int64) {
	if f.cfg.Offline == nil || len(offline) == 0 || m.Kind != "" {
		return
	}
	preview, mentions := Preview(m.Body)
	mentionSet := make(map[int64]struct{}, len(mentions))
	for _, uid := range mentions {
		if uid > 0 {
			mentionSet[uid] = struct{}{}
		}
	}
	for _, uid := range offline {
		_, mentioned := mentionSet[uid]
		f.cfg.Offline.Publish(&offlinev1.OfflineEvent{
			Uid:     uid,
			Conv:    m.Conv,
			Seq:     m.Seq,
			Kind:    m.Kind,
			Preview: preview,
			Count:   1,
			Ts:      m.Ts,
			Mention: mentioned,
			Sender:  m.Sender,
		})
		f.c.OfflineEvents.Add(1)
	}
}

// notifyBatchOffline 给一个批次发触达:只发最新一条用户消息。
//
// 一批是同一会话的连续消息。触达只需要告诉用户"有 N 条新消息",
// 逐条发会让一个 100 条的批刷 100 个事件 —— 合并窗口是推送网关的事,
// 但连发 100 次本身就是浪费。取批内最后一条 kind="" 的(用户消息)。
func (f *Fanout) notifyBatchOffline(msgs []seqmsg.Message, offline []int64) {
	if len(offline) == 0 || len(msgs) == 0 {
		return
	}
	for i := len(msgs) - 1; i >= 0; i-- {
		if msgs[i].Kind == "" {
			f.notifyOffline(msgs[i], offline)
			return
		}
	}
}

// offlineUids 返回 uids 里没出现在 routes 中的那些。
//
// routes 是「网关地址 → 该网关上的 uid」,所以在线集合要把所有网关的
// uid 摊平。presence 查失败时 routes 为 nil/空,整批都会被当成离线 ——
// 这是有意的:宁可多发一条通知,也不要因为一次 Redis 抖动让用户完全
// 收不到提醒(推送网关可以按窗口合并,重复通知的代价比漏通低)。
func offlineUids(uids []int64, routes map[string][]int64) []int64 {
	if len(uids) == 0 {
		return nil
	}
	online := make(map[int64]struct{}, len(uids))
	for _, gws := range routes {
		for _, uid := range gws {
			online[uid] = struct{}{}
		}
	}
	out := make([]int64, 0, len(uids))
	for _, uid := range uids {
		if _, ok := online[uid]; !ok {
			out = append(out, uid)
		}
	}
	return out
}
