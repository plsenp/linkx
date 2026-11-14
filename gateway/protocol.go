// Package gateway 是长连接接入层:把 gwx 的会话事件翻译成 ingress 的投递请求,
// 并把 seq 回复下发给客户端。
//
// 本包不 import Kafka / NATS,只依赖 Sender 接口;transport 与 codec 的装配在
// server.go,进程入口在 cmd/gateway。这样 Handler 的全部行为都能用内存 fake 测。
package gateway

import "encoding/json"

// 命令字。线上宽度 1 字节(见 LengthFieldConfig.CmdSize),所以上限 255;
// 一旦发布就不能改数值,新增只能追加。
const (
	CmdAuth    uint16 = 1 // C→S {"token","device"}
	CmdAuthOK  uint16 = 2 // S→C 空
	CmdSend    uint16 = 3 // C→S {"conv","cmid","body"}
	CmdSendAck uint16 = 4 // S→C {"cmid","seq","dup"}
	CmdPing    uint16 = 5 // C→S 空
	CmdPong    uint16 = 6 // S→C 空
	CmdError   uint16 = 7 // S→C {"code","msg"}
	CmdPush    uint16 = 8 // S→C 预留:pusher 下行
	CmdKick    uint16 = 9 // S→C 顶号通知,随后连接被排空关闭
)

// 错误码。客户端按 code 决定是否重试:auth-failed / bad-request 重试无用,
// timeout 应重发同一条(会命中去重拿回原 seq)。
const (
	CodeUnauthed   = "unauthed"    // 未认证就发了非 Auth 命令
	CodeAuthFailed = "auth-failed" // token 无效
	CodeBadRequest = "bad-request" // payload 解析失败或缺字段
	CodeTimeout    = "timeout"     // 等 seq 回复超时;重发安全
	CodeInternal   = "internal"    // 下游故障
	CodeKicked     = "kicked"      // 同 uid 同 device 的新连接顶掉了本连接
)

// authRequest 是 CmdAuth 的 payload。
//
// 不接收客户端自报的 uid:uid 只由 token 决定,否则任何人都能冒充。
// device 由客户端声明,只用于同 uid 同 device 的顶号,不承担安全语义。
type authRequest struct {
	Token  string `json:"token"`
	Device string `json:"device"`
}

// sendRequest 是 CmdSend 的 payload。Body 是原始字节(JSON 里走 base64),
// 网关不解释内容。
type sendRequest struct {
	Conv string `json:"conv"`
	Cmid string `json:"cmid"`
	Body []byte `json:"body"`
}

// sendAck 回显 cmid,客户端不必依赖帧头 Seq 就能关联(Seq 是连接内的,
// 重连后归零,不适合做业务关联键)。
type sendAck struct {
	Cmid string `json:"cmid"`
	Seq  int64  `json:"seq"`
	Dup  bool   `json:"dup"`
}

type errorFrame struct {
	Code string `json:"code"`
	Msg  string `json:"msg"`
}

func marshal(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		// 这里的类型全是本文件定义的结构体,不可能失败;真失败也只剩内部错误可回。
		return []byte(`{"code":"internal","msg":"marshal"}`)
	}
	return b
}
