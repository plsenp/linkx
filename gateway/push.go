package gateway

import (
	"context"
	"log/slog"

	"github.com/plsenp/gwx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// PushService 实现 GatewayPushService:把 pusher 转来的一条消息扇出到本网关
// 上的连接。
//
// 它与 Handler 只共享 Registry(上行 Bind 登记、下行按 uid 查),没有别的
// 交汇点 —— 双向通路的其余部分互不相干,可以分开改、分开压测。
//
// 为什么按 uid 而不是按 sid 直投:
//
//	presence 里存的是 sid → gateway,但那是注册那一刻的快照。连接断开后
//	TTL 还要兜底一段时间,这期间按 sid 直投会打到已经不存在的会话上,
//	而 Registry 里查 uid 拿到的是实时视图,查不到就是查不到。
type PushService struct {
	gatewayv1.UnimplementedGatewayPushServiceServer

	reg        *gwx.Registry
	maxPayload int
	log        *slog.Logger
}

// NewPushService 构造下行服务。maxPayload 必须与 codec 的上限一致。
//
// 在这里先拒掉超限载荷,而不是让它进 Broadcast:codec.Encode 会对每条连接
// 各失败一次,结果是一整片 failed 而没有任何一条能说清原因。预检让错误
// 只出现一次、且带得上具体数字。
func NewPushService(reg *gwx.Registry, maxPayload int, log *slog.Logger) *PushService {
	if maxPayload <= 0 {
		maxPayload = defaultMaxPayload
	}
	if log == nil {
		log = slog.Default()
	}
	return &PushService{reg: reg, maxPayload: maxPayload, log: log}
}

func (s *PushService) Push(ctx context.Context, req *gatewayv1.PushRequest) (*gatewayv1.PushResponse, error) {
	msg := req.GetMsg()
	if msg == nil {
		return nil, status.Error(codes.InvalidArgument, "msg is required")
	}
	uids := req.GetUids()
	if len(uids) == 0 {
		return &gatewayv1.PushResponse{}, nil
	}
	// 进程正在关停时立刻回绝:让 pusher 尽早退避,而不是等满一个 RPC 超时。
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}

	payload := encode(msg)
	if len(payload) > s.maxPayload {
		s.log.Warn("push payload over codec limit",
			"conv", msg.GetConv(), "seq", msg.GetSeq(),
			"payload", len(payload), "max", s.maxPayload)
		return nil, status.Errorf(codes.InvalidArgument,
			"payload %d exceeds max %d", len(payload), s.maxPayload)
	}

	f := &gwx.Frame{Cmd: CmdPush, Payload: payload}

	// 先把目标连接收齐再一次 Broadcast:它按 codec 分组,整组只编码一次、
	// 共享同一份字节。逐 uid 各调一次会把同一份 payload 编码 N 遍,群消息
	// 的 N 是几百上千,这层开销比扇出本身还大。
	//
	// 容量按 uid 数预分配(单端时正好,多端时再涨一次)—— 稳态下多端是
	// 少数,按 uid 数估比按"uid 数 × 平均端数"省内存。
	conns := make([]gwx.Conn, 0, len(uids))
	offline := 0
	seen := make(map[int64]struct{}, len(uids))
	for _, uid := range uids {
		if uid <= 0 {
			continue // Bind 从不接受非正 uid,这种值只可能是上游算错了
		}
		if _, ok := seen[uid]; ok {
			continue // 上游按网关分组时算重,不该推两遍
		}
		seen[uid] = struct{}{}

		got := s.reg.Sessions(uid, req.GetDevice())
		if len(got) == 0 {
			offline++
			continue
		}
		conns = append(conns, got...)
	}

	// 编码错误在这里已经被预检挡掉了,queued 与 len(conns) 的差额只可能
	// 是连接级的失败(慢消费者、正在关闭)。
	queued, _ := gwx.Broadcast(conns, f)
	return &gatewayv1.PushResponse{
		Delivered: int32(queued),
		Failed:    int32(len(conns) - queued),
		Offline:   int32(offline),
	}, nil
}
