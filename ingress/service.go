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
	"github.com/plsenp/linkx/internal/caller"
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

// RevokePolicy 判定一条撤回能不能发生,并给出被撤回消息的权威信息。
//
// 名字不叫 Validator 是因为它比校验多做一件事:它决定服务端要构造的正文
// (target_sender)。撤回的 body 不由客户端提供,这一点恰好和 Send 相反。
type RevokePolicy interface {
	Check(ctx context.Context, req *ingressv1.RevokeRequest) (RevokeTarget, error)
}

// AdminRevokePolicy 判定管理后台的撤回。与 RevokePolicy 的差别见
// AdminRevokeRules 的注释。
type AdminRevokePolicy interface {
	Check(ctx context.Context, req *ingressv1.AdminRevokeRequest) (RevokeTarget, error)
}

// ServiceConfig 是 gRPC 服务的依赖。Validator / 策略为 nil 表示不校验/未启用。
type ServiceConfig struct {
	Deliverer    Deliverer
	Validator    Validator
	RevokePolicy RevokePolicy
	// AdminRevokePolicy 为 nil 时 AdminRevoke 返回 Unimplemented:
	// 没接管理后台的部署不该有一条能用的删消息接口。
	AdminRevokePolicy AdminRevokePolicy
	SendTimeout       time.Duration // 等 seq 的上限,默认 5s
	Logger            *slog.Logger
}

// Service 实现 IngressService:解码 → 校验 → 投递 → 返回 seq。
//
// 它与 Ingress 同包不是巧合:校验和投递是同一个用例的两步,不独立部署。
// 校验规则变化靠滚动发布,不需要单独扩容。
type Service struct {
	ingressv1.UnimplementedIngressServiceServer

	d       Deliverer
	v       Validator
	rp      RevokePolicy
	arp     AdminRevokePolicy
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
	return &Service{
		d:       cfg.Deliverer,
		v:       cfg.Validator,
		rp:      cfg.RevokePolicy,
		arp:     cfg.AdminRevokePolicy,
		timeout: cfg.SendTimeout,
		log:     cfg.Logger,
	}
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
	ack, err := s.deliver(ctx, deliver.Outbound{
		Conv:   req.GetConv(),
		Sender: strconv.FormatInt(req.GetUid(), 10),
		Device: req.GetDevice(),
		Cmid:   req.GetCmid(),
		Body:   req.GetBody(),
	})
	if err != nil {
		return nil, err
	}
	return &ingressv1.SendResponse{Result: &ingressv1.SendResponse_Ok{Ok: ack}}, nil
}

// Revoke 撤回一条消息:校验 → 构造正文 → 投递。
//
// 它投进流的是一条 kind="revoke" 的记录,被撤回的那一行**一个字都不改**。
// 原因见 BUSINESS.md 第 5 节:归档之后原文在对象存储里,对象不能原地修改;
// 而不改又必然让冷读返回未撤回的原文 —— 那是数据泄露,不是显示问题。
func (s *Service) Revoke(ctx context.Context, req *ingressv1.RevokeRequest) (*ingressv1.RevokeResponse, error) {
	// 同 Send:这些字段网关已经校验过,这里再挡一次。
	if req.GetUid() <= 0 || req.GetConv() == "" || req.GetCmid() == "" {
		return nil, status.Error(codes.InvalidArgument, "uid, conv and cmid are required")
	}
	if req.GetTargetSeq() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "target_seq must be positive")
	}

	// 第一步:判定。不通过就什么都别写 —— 撤回一旦进了流,客户端会照着它
	// 把一条不该消失的消息删掉,而 seq 已经占了位,收不回来。
	// 关掉校验时(本地联调)按客户端说的 target_seq 构造:此时没有任何
	// 归属保证,和「信任调用方」这个开关的语义一致。
	tgt := RevokeTarget{Seq: req.GetTargetSeq()}
	if s.rp != nil {
		t, err := s.rp.Check(ctx, req)
		if err != nil {
			var rej *BusiRejection
			if errors.As(err, &rej) {
				return &ingressv1.RevokeResponse{Result: &ingressv1.RevokeResponse_Error{
					Error: &ingressv1.BusiError{Code: rej.Code, Msg: rej.Msg},
				}}, nil
			}
			// 含 ErrTargetNotStored:目标还没落库。调用方退避重发同一个
			// cmid 是安全的,所以按可重试返回,不能报成「不能撤回」。
			return nil, status.Errorf(codes.Unavailable, "revoke: %v", err)
		}
		tgt = t
	}

	// 第二步:构造正文。撤回的 body 由服务端写 —— target_sender 只有库里
	// 有,客户端自报的话,一条群消息可以被伪造成「A 撤回了 B 的消息」。
	body, err := proto.Marshal(&msgv1.Revoke{
		TargetSeq:    tgt.Seq,
		TargetSender: tgt.Sender,
		Mode:         msgv1.RevokeMode_REVOKE_MODE_SELF,
	})
	if err != nil {
		// proto3 没有必填字段,编码不会失败;走到这里是代码 bug。
		return nil, status.Errorf(codes.Internal, "marshal revoke: %v", err)
	}

	ack, err := s.deliver(ctx, deliver.Outbound{
		Kind:   deliver.KindRevoke,
		Conv:   req.GetConv(),
		Sender: strconv.FormatInt(req.GetUid(), 10),
		Device: req.GetDevice(),
		Cmid:   req.GetCmid(),
		Body:   body,
	})
	if err != nil {
		return nil, err
	}
	return &ingressv1.RevokeResponse{Result: &ingressv1.RevokeResponse_Ok{Ok: ack}}, nil
}

// AdminRevoke 移除一条被举报或审核漏掉的消息。
//
// 权限有两道,刻意冗余:
//  1. 调用方令牌必须被认证为管理端(caller 包的白名单);
//  2. 这里再查一次 ctx 里的 admin 标记。
//
// 第二道看起来多余,但它守的是唯一一条「配错了就能删任何人的消息」的路径:
// 白名单里手滑给网关写个 "*",第一道就形同虚设,而这一条仍然拦得住。
//
// 鉴权关掉的部署(本地联调)没有调用方身份,所以这条 RPC 恒为 PermissionDenied
// —— 「关掉鉴权」和「保留后台删消息的能力」不该同时成立。
func (s *Service) AdminRevoke(ctx context.Context, req *ingressv1.AdminRevokeRequest) (*ingressv1.AdminRevokeResponse, error) {
	if !caller.IsAdmin(ctx) {
		return nil, status.Error(codes.PermissionDenied, "admin caller required")
	}
	if s.arp == nil {
		// 没接管理后台:不要留一条能用的删消息接口。
		return nil, status.Error(codes.Unimplemented, "admin revoke is not configured")
	}
	if req.GetConv() == "" || req.GetCmid() == "" {
		return nil, status.Error(codes.InvalidArgument, "conv and cmid are required")
	}
	if req.GetOperatorUid() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "operator_uid is required")
	}
	if req.GetTargetSeq() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "target_seq must be positive")
	}

	tgt, err := s.arp.Check(ctx, req)
	if err != nil {
		var rej *BusiRejection
		if errors.As(err, &rej) {
			return &ingressv1.AdminRevokeResponse{Result: &ingressv1.AdminRevokeResponse_Error{
				Error: &ingressv1.BusiError{Code: rej.Code, Msg: rej.Msg},
			}}, nil
		}
		return nil, status.Errorf(codes.Unavailable, "admin revoke: %v", err)
	}

	body, err := proto.Marshal(&msgv1.Revoke{
		TargetSeq:    tgt.Seq,
		TargetSender: tgt.Sender,
		Mode:         msgv1.RevokeMode_REVOKE_MODE_MODERATION,
		Reason:       req.GetReason(),
		CaseRef:      req.GetCaseRef(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal admin revoke: %v", err)
	}

	// 记录的 sender 是操作人,不是原发送者。客户端靠 mode 而不是 sender
	// 判断该怎么渲染 —— 让客户端从「sender 是不是群成员」去猜是不可靠的。
	ack, err := s.deliver(ctx, deliver.Outbound{
		Kind:   deliver.KindRevoke,
		Conv:   req.GetConv(),
		Sender: strconv.FormatInt(req.GetOperatorUid(), 10),
		Cmid:   req.GetCmid(),
		Body:   body,
	})
	if err != nil {
		return nil, err
	}
	s.log.Info("admin revoke",
		"conv", req.GetConv(), "target_seq", tgt.Seq, "target_sender", tgt.Sender,
		"operator", req.GetOperatorUid(), "reason", req.GetReason(),
		"case_ref", req.GetCaseRef(), "seq", ack.GetSeq())
	return &ingressv1.AdminRevokeResponse{Result: &ingressv1.AdminRevokeResponse_Ok{Ok: ack}}, nil
}

// deliver 是 Send 与 Revoke 的共同尾巴:投递 → 等 seq → 把结果翻成响应。//
// 抽出来不是为了省几行:两条路径的失败语义必须一模一样(哪些算「可以重试」
// 是协议的一部分),各写一遍迟早会漂。
func (s *Service) deliver(ctx context.Context, m deliver.Outbound) (*ingressv1.SendAck, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	res, err := s.d.Send(ctx, m)
	if err != nil {
		// 无法确定这条是否已被分配 seq。用 Unavailable 表达"可以重试":
		// 调用方重发同一条会命中去重,不会产生第二个 seq。
		return nil, status.Errorf(codes.Unavailable, "deliver: %v", err)
	}
	if res.Invalid {
		// sequencer 判定缺字段,说明网关漏了校验。系统 bug,不是客户端问题。
		return nil, status.Error(codes.Internal, "sequencer rejected record as malformed")
	}
	return &ingressv1.SendAck{Seq: res.Seq, Dup: res.Dup}, nil
}
