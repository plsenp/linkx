package ingress

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/deliver"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

// Deliverer 是"写 raw 并等 seq"的能力。*Ingress 满足它,测试用 fake。
type Deliverer interface {
	Send(ctx context.Context, m deliver.Outbound) (deliver.Result, error)
}

// Validator 是投递前的业务校验。
//
// 校验必须发生在写 raw 之前:一旦分配了 seq 再拒绝,会话流里会留下空洞,
// 客户端的按 seq 排序会永远等一个不来的序号。
//
// 返回 *BusiRejection 表示确定拒收(客户端不该重试);返回其他 error 表示
// 校验组件本身故障(按可重试处理)。
type Validator interface {
	Validate(ctx context.Context, req *ingressv1.SendRequest) error
}

// BusiRejection 是校验给出的业务拒绝。
type BusiRejection struct {
	Code ingressv1.BusiCode
	Msg  string
}

func (e *BusiRejection) Error() string {
	if e.Msg != "" {
		return e.Msg
	}
	return e.Code.String()
}

// ServiceConfig 是 gRPC 服务的依赖。Validator 为 nil 表示不校验。
type ServiceConfig struct {
	Deliverer   Deliverer
	Validator   Validator
	SendTimeout time.Duration // 等 seq 的上限,默认 5s
	Logger      *slog.Logger
}

// Service 实现 IngressService:校验 → 投递 → 返回 seq。
//
// 它与 Ingress 同包不是巧合:校验和投递是同一个用例的两步,不独立部署。
// 校验规则变化靠滚动发布,不需要单独扩容。
type Service struct {
	ingressv1.UnimplementedIngressServiceServer

	d       Deliverer
	v       Validator
	timeout time.Duration
	log     *slog.Logger
}

func NewService(cfg ServiceConfig) *Service {
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{d: cfg.Deliverer, v: cfg.Validator, timeout: cfg.SendTimeout, log: cfg.Logger}
}

func (s *Service) Send(ctx context.Context, req *ingressv1.SendRequest) (*ingressv1.SendResponse, error) {
	// 这些字段网关已经校验过,这里再挡一次:服务可能被别的调用方直接用。
	if req.GetUid() <= 0 || req.GetConv() == "" || req.GetCmid() == "" {
		return nil, status.Error(codes.InvalidArgument, "uid, conv and cmid are required")
	}

	// 第一步:业务校验。必须早于任何写操作。
	if s.v != nil {
		if err := s.v.Validate(ctx, req); err != nil {
			var rej *BusiRejection
			if errors.As(err, &rej) {
				// 确定拒收:正常返回,不是 gRPC error。
				return &ingressv1.SendResponse{
					Result: &ingressv1.SendResponse_Error{Error: &ingressv1.BusiError{
						Code: rej.Code,
						Msg:  rej.Msg,
					}},
				}, nil
			}
			// 校验组件自身故障(查会话库超时等):这条还没写 raw,
			// 让调用方退避重试是安全的。
			return nil, status.Errorf(codes.Unavailable, "validate: %v", err)
		}
	}

	// 第二步:投递。从这里开始才可能分配 seq。
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	res, err := s.d.Send(ctx, deliver.Outbound{
		Conv:   req.GetConv(),
		Sender: strconv.FormatInt(req.GetUid(), 10),
		Device: req.GetDevice(),
		Cmid:   req.GetCmid(),
		Body:   req.GetBody(),
	})
	if err != nil {
		// 无法确定这条是否已被分配 seq。用 Unavailable 表达"可以重试":
		// 调用方重发同一条会命中去重,不会产生第二个 seq。
		return nil, status.Errorf(codes.Unavailable, "deliver: %v", err)
	}
	if res.Invalid {
		// sequencer 判定缺字段,说明网关漏了校验。系统 bug,不是客户端问题。
		return nil, status.Error(codes.Internal, "sequencer rejected record as malformed")
	}

	return &ingressv1.SendResponse{
		Result: &ingressv1.SendResponse_Ok{Ok: &ingressv1.SendAck{
			Seq: res.Seq,
			Dup: res.Dup,
		}},
	}, nil
}
