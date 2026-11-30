// Package gateway 是长连接接入层:把 gwx 的会话事件翻译成 ingress 的投递请求,
// 并把 seq 回复下发给客户端。
//
// 本包不 import Kafka / NATS,只依赖 Sender 接口;transport 与 codec 的装配在
// server.go,进程入口在 cmd/gateway。这样 Handler 的全部行为都能用内存 fake 测。
//
// 协议定义在 proto/linkx/gateway/v1/gateway.proto,生成物在 gen/ 下。
// 帧头(Cmd / Seq)由 gwx 的 LengthField Codec 编解码,payload 是 protobuf。
package gateway

import (
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// 命令字别名。数值定义在 proto,这里只做宽度转换(帧头 Cmd 是 uint16)。
// 新增命令必须先在 proto 里追加,不能在代码里直接造数字。
const (
	CmdAuth    = uint16(gatewayv1.Cmd_CMD_AUTH)     // C→S AuthRequest
	CmdAuthOK  = uint16(gatewayv1.Cmd_CMD_AUTH_OK)  // S→C AuthOK
	CmdSend    = uint16(gatewayv1.Cmd_CMD_SEND)     // C→S SendRequest
	CmdSendAck = uint16(gatewayv1.Cmd_CMD_SEND_ACK) // S→C SendAck
	CmdPing    = uint16(gatewayv1.Cmd_CMD_PING)     // C→S 空
	CmdPong    = uint16(gatewayv1.Cmd_CMD_PONG)     // S→C 空
	CmdError   = uint16(gatewayv1.Cmd_CMD_ERROR)    // S→C Error
	CmdPush    = uint16(gatewayv1.Cmd_CMD_PUSH)     // S→C Push,由 pusher 触发
	CmdKick    = uint16(gatewayv1.Cmd_CMD_KICK)     // S→C Kick,随后关闭
	CmdHistory = uint16(gatewayv1.Cmd_CMD_HISTORY)  // C→S HistoryRequest
	// CmdHistoryResult 是历史查询的应答,帧头 Seq 与请求一致。
	CmdHistoryResult = uint16(gatewayv1.Cmd_CMD_HISTORY_RESULT)

	// 冷读是一对「建任务 + 轮询」的往返。文件本身不走这条连接:
	// 帧上限 64KB,几 MB 的导出对象走网关等于自己造一个分段协议,
	// 客户端拿 download_path 走独立的 HTTP 端点。
	CmdExportCreate       = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_CREATE)        // C→S ExportCreateRequest
	CmdExportCreateResult = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_CREATE_RESULT) // S→C ExportCreateResult
	CmdExportGet          = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_GET)           // C→S ExportGetRequest
	CmdExportGetResult    = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_GET_RESULT)    // S→C ExportGetResult

	// 撤回。独立命令而不是带特殊 body 的 Send:它的正文由服务端构造,
	// 客户端只给 target_seq。
	CmdRevoke    = uint16(gatewayv1.Cmd_CMD_REVOKE)     // C→S RevokeRequest
	CmdRevokeAck = uint16(gatewayv1.Cmd_CMD_REVOKE_ACK) // S→C RevokeAck

	// 已读位置。它不是消息:不占 seq、不进历史、不推送。客户端按连接内
	// 的帧 Seq 关联请求与应答,与 Send 用的是同一套机制。
	CmdRead            = uint16(gatewayv1.Cmd_CMD_READ)              // C→S ReadRequest
	CmdReadAck         = uint16(gatewayv1.Cmd_CMD_READ_ACK)          // S→C ReadAck
	CmdReadQuery       = uint16(gatewayv1.Cmd_CMD_READ_QUERY)        // C→S ReadQuery
	CmdReadQueryResult = uint16(gatewayv1.Cmd_CMD_READ_QUERY_RESULT) // S→C ReadQueryResult
	CmdDialogs         = uint16(gatewayv1.Cmd_CMD_DIALOGS)           // C→S 空
	CmdDialogsResult   = uint16(gatewayv1.Cmd_CMD_DIALOGS_RESULT)    // S→C DialogsResult

	// 会话管理是一对命令:oneof 里的操作(create/add/remove/dissolve),
	// 结果只有「受理/失败」。状态变化由 conv_event 推送到达,Result 不带业务
	// 数据。失败不断连接(与 CMD_READ 同款):这些操作不占 seq。
	CmdConvOp       = uint16(gatewayv1.Cmd_CMD_CONV_OP)        // C→S ConvOpRequest
	CmdConvOpResult = uint16(gatewayv1.Cmd_CMD_CONV_OP_RESULT) // S→C ConvOpResult

	// 群成员列表是读命令,单独一对:CONV_OP 的每个分支都是写,响应只有成功/失败。
	CmdConvMembers       = uint16(gatewayv1.Cmd_CMD_CONV_MEMBERS)        // C→S ConvMembersRequest
	CmdConvMembersResult = uint16(gatewayv1.Cmd_CMD_CONV_MEMBERS_RESULT) // S→C ConvMembersResult

	// 用户资料批量查询。客户端本地缓存缺哪些 uid 就一次问一批。
	CmdProfiles       = uint16(gatewayv1.Cmd_CMD_PROFILES)        // C→S ProfilesRequest
	CmdProfilesResult = uint16(gatewayv1.Cmd_CMD_PROFILES_RESULT) // S→C ProfilesResult
)

// 错误码别名。客户端按值分支,不匹配字符串;Error.msg 只给人看。
const (
	CodeUnauthed   = gatewayv1.ErrorCode_ERROR_CODE_UNAUTHED
	CodeAuthFailed = gatewayv1.ErrorCode_ERROR_CODE_AUTH_FAILED
	CodeBadRequest = gatewayv1.ErrorCode_ERROR_CODE_BAD_REQUEST
	CodeTimeout    = gatewayv1.ErrorCode_ERROR_CODE_TIMEOUT
	CodeInternal   = gatewayv1.ErrorCode_ERROR_CODE_INTERNAL
	// CodeRetry 表示服务端暂时不可用,但**确定没有写入**:校验组件故障、
	// NATS 断连等。与 TIMEOUT 分开:TIMEOUT 是「可能已写」,网关会断连;
	// RETRY 是「确定未写」,连接保持,客户端退避后原样重发是安全的。
	CodeRetry = gatewayv1.ErrorCode_ERROR_CODE_RETRY
	CodeKicked     = gatewayv1.ErrorCode_ERROR_CODE_KICKED
	// CodeUnsupportedProto 只出现在认证阶段:客户端声明的 proto 超出服务端上限。
	// 客户端应按它提示"请升级 App",而不是重试。
	CodeUnsupportedProto = gatewayv1.ErrorCode_ERROR_CODE_UNSUPPORTED_PROTO
	// CodeForbidden 表示调用方不是该会话的成员。与业务拒绝段(100+)分开:
	// 那个是「你在这个群里但发不了」,这个是「你根本不在这个会话里」。
	CodeForbidden = gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN
	// CodeNotFound 表示要的东西不存在或已过期。客户端应重建,不要重发。
	CodeNotFound = gatewayv1.ErrorCode_ERROR_CODE_NOT_FOUND
	// CodeRevokeDenied 表示这条消息不能撤回:不是自己的、不是可撤回的类型、
	// 或者目标不存在。三种原因共用一个码 —— 对用户而言结论一样。
	CodeRevokeDenied = gatewayv1.ErrorCode_ERROR_CODE_REVOKE_DENIED
	// CodeRevokeExpired 表示超过撤回时间窗口。与 Denied 分开是为了让客户端
	// 能说清「超过 2 分钟不能撤回」而不是笼统的「不能撤回」。
	CodeRevokeExpired = gatewayv1.ErrorCode_ERROR_CODE_REVOKE_EXPIRED
	// CodePrecondition 表示「权限够,但会话当前状态不允许」:群已解散、
	// 群主不能退群、目标本来就不在群里。与 FORBIDDEN 分开 —— UI 提示不同。
	CodePrecondition = gatewayv1.ErrorCode_ERROR_CODE_PRECONDITION
	// CodeAlreadyExists 表示资源已存在。目前只有建群:客户端生成的 conv_id
	// 在「超时重试」时会撞上自己刚建的那个。SDK 把「自己刚发起的 conv_id
	// 撞上它」理解为成功。
	CodeAlreadyExists = gatewayv1.ErrorCode_ERROR_CODE_ALREADY_EXISTS
)

// maxProtocolVersion 是服务端能安全解释的协议版本上限。
//
// AuthRequest.proto 超过它的客户端在认证阶段就被拒:老服务端遇到新客户端的帧
// 只能靠"未知字段被忽略"碰运气,早拒能换来确定的行为和明确的错误。
// 0 视为 1(字段是后加的,老客户端不会填)。
const maxProtocolVersion = 1

// encode 序列化。生成的 message 在 proto3 下没有 required 字段,序列化不会失败;
// 真失败也只可能是代码 bug,不是运行时状况,所以不把它做成可返回的错误。
func encode(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		return nil
	}
	return b
}

// protoVersion 把客户端声明的版本归一化。
func protoVersion(v uint32) uint32 {
	if v == 0 {
		return 1
	}
	return v
}
