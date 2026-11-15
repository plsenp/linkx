// Package deliver 定义「投递一条上行消息」的数据形状。
//
// 它单独成包是为了切断反向依赖:数据结构(Outbound / Result)放这里,接口由
// 消费方自己定义(gateway.Sender)。否则 ingress 要 import gateway 才能实现
// 接口,而 ingressclient 又要 import gateway 才能消费 —— 一条本不必要的链。
//
// 依赖方向:gateway → deliver,ingress → deliver,ingressclient → deliver。
// 谁也不依赖谁。
package deliver

// Kind 的取值。空串表示用户消息。
const (
	// KindConvEvent 标记一条由 conv outbox 投递的事件消息。它的 body 是
	// linkx.conv.v1.ConvEvent,不是用户内容。
	//
	// 这个字段只能由进程内调用方设置:gateway 的 SendRequest 没有对应字段,
	// 客户端无法伪造它往消息流里注入「X 退群了」。
	KindConvEvent = "conv_event"
)

// Outbound 是一条待定序的上行消息。
type Outbound struct {
	Kind   string // 空 = 用户消息;KindConvEvent = 会话状态事件
	Conv   string
	Sender string // 十进制 uid
	Device string // 发送端设备标识,用于多端策略与风控
	Cmid   string // 客户端幂等键
	Body   []byte
}

// Result 是投递结果。三态互斥,由高到低判断:
//
//	Invalid  sequencer 判定记录畸形(系统 bug)
//	Busi     业务拒绝,确定未接收,不要重试
//	其余     成功,Seq 是会话内序号
type Result struct {
	Seq     int64
	Dup     bool
	Invalid bool
	Busi    *BusiError
}

// BusiError 是业务拒绝。Code 取网关协议 ErrorCode 的 100 以上段位 ——
// 具体枚举由调用方解释,本包只传值。
type BusiError struct {
	Code int32
	Msg  string
}
