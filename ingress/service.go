package ingress

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/deliver"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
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
// content 是已经解好的正文(见 Service.Send 的第一步)。它由 Service 解一次
// 后传给链上的每个校验器 —— 每个校验器自己解一遍会把同一个 protobuf 解 N 次,
// 而这条路径上的每条消息都要付这个成本。
//
// 返回 *BusiRejection 表示确定拒收(客户端不该重试);返回其他 error 表示
// 校验组件本身故障(按可重试处理)。
type Validator interface {
	Validate(ctx context.Context, req *ingressv1.SendRequest, content *msgv1.Content) error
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

// Service 实现 IngressService:解码 → 校验 → 投递 → 返回 seq。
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

	// 第一步:解正文。必须在任何校验之前 —— 校验的对象就是它。
	//
	// 解不出来是客户端 bug(BAD_REQUEST),不是业务拒绝:用户能做的只有升级
	// 客户端,而"改一下内容再发"是另一回事。两类错误的提示与重试语义不同。
	var content msgv1.Content
	if err := proto.Unmarshal(req.GetBody(), &content); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "body is not a valid Content: %v", err)
	}
	if content.GetBody() == nil {
		// 空 body 解出来是合法的空 Content(proto3 语义),但没有任何内容类型。
		// 放过去的话,下游会存一条谁也渲染不了的消息。
		return nil, status.Error(codes.InvalidArgument, "body has no content type")
	}

	// 第二步:业务校验。必须早于任何写操作。
	if s.v != nil {
		if err := s.v.Validate(ctx, req, &content); err != nil {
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

	// 第三步:投递。从这里开始才可能分配 seq。
	//
	// 注意传的是原始 req.Body,不是重新编码的 content。重新 marshal 有两个
	// 代价:① 未知字段会丢(旧版服务端遇到新版客户端的字段就会吃掉它);
	// ② 字节变化会让"同一条消息"在链路上有两种表示,排查时对不上。
	// 解码只服务于校验,不改写报文。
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
