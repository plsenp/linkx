package read

import (
	"github.com/plsenp/linkx/internal/conv"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// ReceiptPub 把一条已读回执事件交给推送层。
//
// 窄到只有一个方法,参数直接用线上 proto:回执从 MarkRead 到 NATS 到
// pusher 到网关,全链路同一份定义,任何一处多包一层都只会多一处要同步。
//
// 实现方必须理解 fire-and-forget 语义:Publish 返回错误时调用方只记日志,
// **不会**把 MarkRead 变成失败 —— 回执丢了由客户端 GetReads 拉取兜底,
// 让一次「读到了但通知没送到」变成一次失败的写,是用状态一致性的代价
// 换通知的实时性,方向反了。
type ReceiptPub interface {
	Publish(receipt *readv1.ReadReceipt)
}

// publishReceipt 在 MarkRead 落库成功后调用。
//
// 只发单聊:群聊不显示"谁读到哪"(proto 里 GetReadsRequest 的注释),
// 把每个成员的每次已读推给全体成员是纯粹的流量浪费 —— 这个决策放
// 发布侧而不是推送侧,因为群聊回执**没有任何消费者**,发出去就是
// 白扔带宽。ParsePair 失败(群会话/畸形 id)一律静默跳过。
//
// ts 用落库返回的 UpdatedTS:它是位置**真正前进**的时刻,与「回执发出
// 的时刻」无关 —— 重复上报(位置没变)不该让客户端的"已读于 xx"跳动。
//
// 调用点在 MarkRead 应答构造之前,但发布失败不影响应答:Publish 的
// 契约就是尽力而为(见接口注释)。
func (s *Service) publishReceipt(convID string, st State) {
	if s.receipts == nil {
		return // 未配置推送通道:行为退化为纯拉取,不是错误
	}
	if _, _, ok := conv.ParsePair(convID); !ok {
		return // 群会话:不推回执(显式决策,见 read.proto 的 ReadReceipt)
	}
	s.receipts.Publish(&readv1.ReadReceipt{
		Conv: convID, Uid: st.UID, Seq: st.LastSeq, Ts: st.UpdatedTS,
	})
}
