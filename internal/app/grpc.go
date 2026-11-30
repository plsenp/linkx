package app

import "google.golang.org/grpc"

// MaxMessageBytes 是服务间 gRPC 的收发上限。
//
// gRPC 默认 4MiB。历史分页(200 条 × 单条 body 上限)与推送批量在极端
// 情况下都会超过它:客户端侧报 ResourceExhausted,而服务端日志里什么都
// 看不到 —— 这是最难排查的一类失败。16MiB 给 protobuf 信封留足余量,
// 同时仍远小于进程内存预算。
const MaxMessageBytes = 16 << 20

// ServerOptions 是服务端统一的 gRPC 选项。
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(MaxMessageBytes),
		grpc.MaxSendMsgSize(MaxMessageBytes),
	}
}

// DialOptions 是客户端统一的 gRPC 选项。
//
// 收发上限必须在客户端也设:接收上限是客户端本地限制,服务端设了不影响
// 客户端拒绝一条 8MiB 的响应。
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(MaxMessageBytes),
			grpc.MaxCallSendMsgSize(MaxMessageBytes),
		),
	}
}
