// Package kafkawire 是 raw 与 kafka-seq 两个 topic 的记录头契约。
//
// 为什么单独成包:这些 header 是生产方(ingress、sequencer)与消费方
// (sequencer、store、pusher、bizevent)之间的线上约定,改一个字符串不会
// 编译报错,只会静默丢字段。契约必须只有一份,而且不能被某个实现包独占。
//
// 之前常量放在 internal/sequencer 里:入口层(internal/ingress)与解析层
// (internal/seqmsg)为了 4 个字符串 import 整个定序引擎,纯入口进程因此
// 把 sequencer 的依赖图(以及 adapter/kafkarun)拖进二进制。契约搬到
// 这里之后,依赖方向变成"大家 → kafkawire",与引擎实现无关。
//
// 本包 stdlib-only(实际上是零依赖):它只放线上格式的字面值,不放逻辑。
package kafkawire

// 记录头约定。raw 与 kafka-seq 的消费方(ingress / store / pusher)共用
// 这些常量。
const (
	HdrSender      = "sender"      // raw:发送者 uid
	HdrClientMsgID = "cmid"        // raw:客户端消息 id
	HdrReply       = "reply"       // raw:NATS reply subject,可空
	HdrKind        = "kind"        // raw:消息种类,空=用户消息;sequencer 不解释它
	HdrDevice      = "device"      // raw:发送端设备标识,空=未知;只做风控/多端策略,不落库
	HdrTraceParent = "traceparent" // raw/seq:W3C traceparent,异步链路追踪(OB-01)
	HdrSeq         = "seq"         // seq:8B 大端
	HdrTs          = "ts"          // seq:8B 大端,单调时间包络(ms)
	HdrRawOffset   = "raw_off"     // seq:8B 大端,对应 raw offset
)
