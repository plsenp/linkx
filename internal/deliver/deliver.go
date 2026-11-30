// Package deliver 定义「投递一条上行消息」的数据形状。
//
// 它单独成包是为了切断反向依赖:数据结构(Outbound / Result)放这里,接口由
// 消费方自己定义(gateway.Sender)。否则 ingress 要 import gateway 才能实现
// 接口,而 ingressclient 又要 import gateway 才能消费 —— 一条本不必要的链。
//
// 依赖方向:gateway → deliver,ingress → deliver,ingressclient → deliver。
// 谁也不依赖谁。
package deliver

import "errors"

// Kind 的取值。空串表示用户消息。
const (
	// KindConvEvent 标记一条由 conv outbox 投递的事件消息。它的 body 是
	// linkx.conv.v1.ConvEvent,不是用户内容。
	//
	// 这个字段只能由进程内调用方设置:gateway 的 SendRequest 没有对应字段,
	// 客户端无法伪造它往消息流里注入「X 退群了」。
	KindConvEvent = "conv_event"
	// KindRevoke 标记一条撤回记录。它的 body 是 linkx.msg.v1.Revoke,
	// 由 ingress 构造,不是客户端透传的字节。
	//
	// 撤回是一条**追加**的记录,不是对被撤回行的改写:归档之后原文在对象
	// 存储里,改不动;而不改又必然让冷读返回原文。客户端负责把它合并到
	// target_seq 上。见 docs/business.md 第 5 节。
	KindRevoke = "revoke"
	// KindReadReceipt 标记一条已读回执推送。它的 body 是
	// linkx.read.v1.ReadReceipt,由 pusher 从 NATS 事件构造。
	//
	// 已读回执与 conv_event/revoke 的本质区别:它**不占 seq**。后两者是
	// 会话流里的追加记录,客户端按 (conv, seq) 去重排序;回执是动作通知,
	// 丢了由 GetReads 拉取兜底,塞进消息流反而会让 seq 被高频的上报打爆。
	// 所以它的 Seq 恒为 0,客户端按 kind 分支,不看序号。
	KindReadReceipt = "read"
	// KindCardUpdate 标记一条卡片状态更新记录。它的 body 是
	// linkx.msg.v1.CardUpdate,由 ingress 构造(业务系统调 UpdateCardState)。
	//
	// 与 revoke 同一套哲学:追加记录、不改原消息。客户端按 target_seq 找到
	// 卡片、revision 更大才应用 —— 离线重连拉历史即可对齐状态。
	KindCardUpdate = "card_update"
)

// ReceiptSubject 是已读回执事件的 NATS subject。
//
// 它是**跨进程契约**:发布端(read 服务,在 core/ingress 进程里)与订阅端
// (pusher,形态 B 是独立进程)必须用同一个值。两边各写一个常量是行不通的
// —— 只要有一侧改了(或配置成别的值),回执就静默全丢:NATS 不报错,
// 订阅端只是永远收不到消息。
//
// 所以它只在这里定义一次,两个包都引用它。需要改 subject 就改这一处,
// 不通过配置暴露 —— 一个只影响内部总线、且必须两端一致的 key 适合
// 编译期固定,不适合让运维在两个 json 里对齐。
const ReceiptSubject = "linkx.read.receipt"

// Outbound 是一条待定序的上行消息。
type Outbound struct {
	Kind   string // 空 = 用户消息;其余见上面的常量
	Conv   string
	Sender string // 十进制 uid
	Device string // 发送端设备标识,用于多端策略与风控
	Cmid   string // 客户端幂等键
	Body   []byte
}

// Revoke 是一条待定序的撤回请求。
//
// 它不复用 Outbound:撤回的正文由服务端构造(target_sender 要查库),客户端
// 只给 target_seq。塞进 Outbound 会多出一个「只在 Kind=revoke 时有意义」
// 的字段,而且 Body 与 TargetSeq 会互相矛盾 —— 到底以哪个为准?
type Revoke struct {
	Conv      string
	Sender    string // 十进制 uid,来自网关认证
	Device    string
	Cmid      string // 幂等键,与 Send 同一套去重
	TargetSeq int64
}

// AdminRevoke 是一条待定序的**后台**撤回请求。
//
// 与 Revoke 分开:它没有 Sender(发送者是谁要查库,不是调用方说的),
// 多两个审计字段。合并成一个结构会让「Sender 到底是谁」变得含糊,
// 而这正是两条路径最关键的区别。
type AdminRevoke struct {
	Conv        string
	TargetSeq   int64
	OperatorUID int64  // 操作人,写进记录的 sender
	Cmid        string // 幂等键,后台生成
	Reason      string // 稳定的短标识,不是给人看的句子
	CaseRef     string // 关联举报单/工单,不透明
}

// ServiceSend 是一条以服务身份写入的消息:bot 自动回复、通话记录。
//
// 它不复用 Outbound,因为语义不同:Outbound.Sender 是「网关认证过的用户」,
// 而 AsUID 是「调用方声称要代表的人」—— 后者的合法性由调用方配置决定
// (caller.Entry.uid / content),不由这个结构决定。混成一个类型会让「谁
// 能代表谁」这件事在类型系统里看不出区别。
type ServiceSend struct {
	AsUID  int64
	Device string
	Conv   string
	Cmid   string // 幂等键。通话服务应该用 call_id。
	Body   []byte // linkx.msg.v1.Content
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

// NotWrittenError 表示「确定没有写入 raw」:调用方重试同一条消息是安全的,
// 不会产生第二个 seq。
//
// 与普通错误的分界是协议的一部分:网关据此决定「回可重试错误帧并保持连接」
// 还是「按可能已写处理、断连让客户端重连重发」。区分错的代价是:
//   - 把「确定未写」当「可能已写」:校验组件抖一下就把所有在途连接打断,
//     重连/重新认证风暴放大故障;
//   - 把「可能已写」当「确定未写」:客户端立即重试同一条,靠 cmid 去重兜底,
//     不会产生重复消息,但会多一次无效投递。
//
// 所以默认(普通 error)按「可能已写」处理,只有明确知道没写的路径才用
// NotWritten 标记。
type NotWrittenError struct {
	Err error
}

func (e *NotWrittenError) Error() string {
	if e.Err == nil {
		return "deliver: record was not written"
	}
	return e.Err.Error()
}

func (e *NotWrittenError) Unwrap() error { return e.Err }

// NotWritten 把 err 标记为「确定未写」。err 为 nil 时返回 nil。
func NotWritten(err error) error {
	if err == nil {
		return nil
	}
	return &NotWrittenError{Err: err}
}

// IsNotWritten 判断 err 是否被标记为「确定未写」。
func IsNotWritten(err error) bool {
	var e *NotWrittenError
	return errors.As(err, &e)
}
