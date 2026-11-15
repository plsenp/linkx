// Package message 实现 MessageService:接收网关转交的上行消息,交给 ingress 投递,
// 把 seq 或业务拒绝转成 RPC 返回。
//
// 本包只做协议转换与参数校验。业务规则(群成员、禁言、黑名单)需要同步可读的
// 会话状态,属于后续要接的 Validator —— 校验必须发生在写 raw 之前,否则分配了
// seq 再拒绝会在会话流里留下空洞。
package message

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/deliver"
	messagev1 "github.com/plsenp/linkx/proto/linkx/message/v1"
)

// Deliverer 是"写 raw 并等 seq"的能力。*ingress.Ingress 满足它,测试用 fake。
type Deliverer interface {
	Send(ctx context.Context, m deliver.Outbound) (deliver.Result, error)
}

type Config struct {
	Deliverer   Deliverer
	SendTimeout time.Duration // 等 seq 的上限,默认 5s
	Logger      *slog.Logger
}

type Server struct {
	messagev1.UnimplementedMessageServiceServer

	d       Deliverer
	timeout time.Duration
	log     *slog.Logger
}

func NewServer(cfg Config) *Server {
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Server{d: cfg.Deliverer, timeout: cfg.SendTimeout, log: cfg.Logger}
}

func (s *Server) Send(ctx context.Context, req *messagev1.SendRequest) (*messagev1.SendResponse, error) {
	// 这些字段网关已经校验过,这里再挡一次:消息服务可能被别的调用方直接用。
	if req.GetUid() <= 0 || req.GetConv() == "" || req.GetCmid() == "" {
		return nil, status.Error(codes.InvalidArgument, "uid, conv and cmid are required")
	}

	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()

	res, err := s.d.Send(ctx, deliver.Outbound{
		Conv:   req.GetConv(),
		Sender: strconv.FormatInt(req.GetUid(), 10),
		Cmid:   req.GetCmid(),
		Body:   req.GetBody(),
	})
	if err != nil {
		// 无法确定这条是否已被分配 seq。用 Unavailable 表达"可以重试":
		// 调用方重发同一条会命中去重,不会产生第二个 seq。
		return nil, status.Errorf(codes.Unavailable, "deliver: %v", err)
	}
	if res.Invalid {
		// sequencer 判定缺字段,说明网关漏了校验。这是系统 bug,不是客户端问题,
		// 所以用 Internal 而不是业务拒绝。
		return nil, status.Error(codes.Internal, "sequencer rejected record as malformed")
	}
	// res.Busi 这里不处理:当前 ingress 不产生业务拒绝。等 Validator 接进来
	// (校验必须发生在写 raw 之前),把 res.Busi 转成 SendResponse_Error 即可。

	return &messagev1.SendResponse{
		Result: &messagev1.SendResponse_Ok{Ok: &messagev1.SendAck{
			Seq: res.Seq,
			Dup: res.Dup,
		}},
	}, nil
}
