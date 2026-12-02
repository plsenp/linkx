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

	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/deliver"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// Deliverer 是"写 raw 并等 seq"的能力。*Ingress 满足它,测试用 fake。
type Deliverer interface {
	Send(ctx context.Context, m deliver.Outbound) (deliver.Result, error)
}

// Envelope 是校验需要的发送上下文。
//
// 它不绑定具体的 RPC 请求类型:Send 与 SendAsService 走同一套校验,
// 而两者的请求消息字段不同。让 Validator 依赖 SendRequest,另一条路径
// 就只能「造一个假的 SendRequest」来调它 —— 那会随着 SendRequest 长出新
// 字段而慢慢失真(新字段该校验时没人填,而编译器不会提醒)。
type Envelope struct {
	UID    int64
	Conv   string
	Device string
	Cmid   string
}

// 两个请求类型各自有构造方法,而不是让 Validator 吃 SendRequest:
// 见 Envelope 的注释。
func envelopeOfSend(r *ingressv1.SendRequest) Envelope {
	return Envelope{UID: r.GetUid(), Conv: r.GetConv(), Device: r.GetDevice(), Cmid: r.GetCmid()}
}

func envelopeOfService(r *ingressv1.SendAsServiceRequest) Envelope {
	return Envelope{UID: r.GetAsUid(), Conv: r.GetConv(), Device: r.GetDevice(), Cmid: r.GetCmid()}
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
	Validate(ctx context.Context, env Envelope, content *msgv1.Content) error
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
	// CardUpdatePolicy 判定卡片状态更新能不能发生;nil 表示不校验(本地联调)。
	CardUpdatePolicy CardUpdatePolicy
	SendTimeout      time.Duration // 等 seq 的上限,默认 5s
	// Observer 观测 deliver 阶段(send / total);nil = 关闭。
	Observer StageObserver
	// MaxBodyBytes 是单条消息正文的硬上限,默认 60KB。网关的长连接帧上限
	// 是 64KB,而 gRPC 入口(SendAsService / UpdateCardState)默认能收 4MB ——
	// 不在这里拦,就能写进一条「永远推不出去、翻页也拿不到」的消息。
	MaxBodyBytes int
	Logger       *slog.Logger
}

// Service 实现 IngressService:解码 → 校验 → 投递 → 返回 seq。
//
// 它与 Ingress 同包不是巧合:校验和投递是同一个用例的两步,不独立部署。
// 校验规则变化靠滚动发布,不需要单独扩容。
type Service struct {
	ingressv1.UnimplementedIngressServiceServer

	d        Deliverer
	v        Validator
	rp       RevokePolicy
	arp      AdminRevokePolicy
	cup      CardUpdatePolicy
	timeout  time.Duration
	maxBody  int
	observer StageObserver // nil = 不观测
	log      *slog.Logger
}

func NewService(cfg ServiceConfig) *Service {
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = 5 * time.Second
	}
	if cfg.MaxBodyBytes <= 0 {
		// 64KB 帧上限减去 protobuf 信封(conv/sender/kind/seq 等)的余量。
		cfg.MaxBodyBytes = 60 << 10
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{
		d:       cfg.Deliverer,
		v:       cfg.Validator,
		rp:      cfg.RevokePolicy,
		arp:     cfg.AdminRevokePolicy,
		cup:     cfg.CardUpdatePolicy,
		timeout: cfg.SendTimeout,
		maxBody: cfg.MaxBodyBytes,
		log:     cfg.Logger,
	}
}

func (s *Service) Send(ctx context.Context, req *ingressv1.SendRequest) (*ingressv1.SendResponse, error) {
	// 这些字段网关已经校验过,这里再挡一次:服务可能被别的调用方直接用。
	if req.GetUid() <= 0 || req.GetConv() == "" || req.GetCmid() == "" {
		return nil, status.Error(codes.InvalidArgument, "uid, conv and cmid are required")
	}

	// 解码 → 校验 → 投递。与 SendAsService 共用,见 deliverContent。
	//
	// 注意传的是原始 req.Body,不是重新编码的 content:重新 marshal 有两个
	// 代价 —— ① 未知字段会丢(旧版服务端遇到新版客户端的字段就会吃掉它);
	// ② 字节变化会让"同一条消息"在链路上有两种表示,排查时对不上。
	// 解码只服务于校验,不改写报文。
	ack, err := s.deliverContent(ctx, envelopeOfSend(req), req.GetBody())
	if err != nil {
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
		// 校验组件自身故障或投递失败:这条还没写 raw(或不确定),
		// 让调用方退避重试是安全的。
		return nil, err
	}
	return &ingressv1.SendResponse{Result: &ingressv1.SendResponse_Ok{Ok: ack}}, nil
}

// Revoke 撤回一条消息:校验 → 构造正文 → 投递。
//
// 它投进流的是一条 kind="revoke" 的记录,被撤回的那一行**一个字都不改**。
// 原因见 docs/business.md 第 5 节:归档之后原文在对象存储里,对象不能原地修改;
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

// UpdateCardState 把卡片处理状态写回消息流(追加一条 kind="card_update")。
//
// 权限两道:
//  1. caller 白名单(方法级):只有业务服务配了这条 RPC 才能调;
//  2. 这里再校验 caller 的绑定 uid 必须等于卡片发送者 —— 一个服务只能更新
//     自己 bot 发出的卡片,不能改别人的。
//
// validation 关闭时(本地联调)没有 caller 身份,跳过第 2 道,与 Revoke 一致。
func (s *Service) UpdateCardState(ctx context.Context, req *ingressv1.UpdateCardStateRequest) (*ingressv1.UpdateCardStateResponse, error) {
	// 参数再挡一次(服务可能被别的调用方直接用)。
	if req.GetConv() == "" || req.GetTargetSeq() <= 0 || req.GetCardId() == "" || req.GetCmid() == "" {
		return nil, status.Error(codes.InvalidArgument, "conv, target_seq, card_id and cmid are required")
	}

	// 第一步:判定目标消息。必须存在、是用户消息、且是 card_id 一致的卡片。
	tgt := CardTarget{Seq: req.GetTargetSeq(), Sender: req.GetUpdatedBy()}
	if s.cup != nil {
		t, err := s.cup.Check(ctx, req)
		if err != nil {
			var rej *BusiRejection
			if errors.As(err, &rej) {
				return &ingressv1.UpdateCardStateResponse{
					Result: &ingressv1.UpdateCardStateResponse_Error{
						Error: &ingressv1.BusiError{Code: rej.Code, Msg: rej.Msg},
					},
				}, nil
			}
			return nil, status.Errorf(codes.Unavailable, "update card state: %v", err)
		}
		tgt = t
	}

	// 第二步:权限 —— caller 只能更新自己发出的卡片。
	if id, ok := caller.FromContext(ctx); ok {
		if id.UID <= 0 || id.UID != tgt.Sender {
			return nil, status.Error(codes.PermissionDenied, "caller may only update cards sent by itself")
		}
		if !id.AllowsContent(deliver.KindCardUpdate) {
			return nil, status.Error(codes.PermissionDenied, "caller may not write card_update")
		}
	}

	// 第三步:构造正文并投递。revision 由业务系统保证单调,linkx 不做状态表。
	body, err := proto.Marshal(&msgv1.CardUpdate{
		TargetSeq:   tgt.Seq,
		CardId:      req.GetCardId(),
		Revision:    req.GetRevision(),
		State:       req.GetState(),
		Payload:     req.GetPayload(),
		UpdatedBy:   req.GetUpdatedBy(),
		UpdatedAtMs: time.Now().UnixMilli(),
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "marshal card_update: %v", err)
	}
	ack, err := s.deliver(ctx, deliver.Outbound{
		Kind:   deliver.KindCardUpdate,
		Conv:   req.GetConv(),
		Sender: strconv.FormatInt(tgt.Sender, 10),
		Cmid:   req.GetCmid(),
		Body:   body,
	})
	if err != nil {
		return nil, err
	}
	return &ingressv1.UpdateCardStateResponse{
		Result: &ingressv1.UpdateCardStateResponse_Ok{Ok: ack},
	}, nil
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
	// 正文上限是所有写入口的共同约束(Send / SendAsService / UpdateCardState
	// 都经过这里):超过网关帧预算的正文能写进 raw,但永远推不出去、翻页也
	// 拿不到 —— 必须在写之前拒绝。gRPC 默认能收 4MB,不拦的话这条路径就是
	// 一个「可入库但不可读」的黑洞。
	if s.maxBody > 0 && len(m.Body) > s.maxBody {
		return nil, status.Errorf(codes.InvalidArgument,
			"body too large: %d bytes, limit %d", len(m.Body), s.maxBody)
	}

	start := time.Now()
	if s.observer != nil {
		defer func() { s.observer.Observe("total", time.Since(start)) }()
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	sendStart := time.Now()
	res, err := s.d.Send(ctx, m)
	if s.observer != nil {
		s.observer.Observe("send", time.Since(sendStart))
	}
	if err != nil {
		// 错误语义二分,决定网关是「回可重试错误并保持连接」还是「断连」:
		//   - 确定未写(NotWritten,如 NATS 断连的 fail-fast):FailedPrecondition,
		//     客户端原样重发安全,连接不该断;
		//   - 可能已写(produce 成功但等 seq 超时等):Unavailable,网关回
		//     TIMEOUT 并断连,客户端重连后带同一个 cmid 重发,靠去重兜底。
		if deliver.IsNotWritten(err) {
			return nil, status.Errorf(codes.FailedPrecondition, "deliver (not written): %v", err)
		}
		return nil, status.Errorf(codes.Unavailable, "deliver: %v", err)
	}
	if res.Invalid {
		// sequencer 判定记录畸形,说明网关漏了校验。系统 bug,但**确定未写**:
		// 用 InvalidArgument 而不是 Internal,让网关回错误帧并保持连接 ——
		// 一条畸形记录不该把整条连接打断。
		return nil, status.Error(codes.InvalidArgument, "sequencer rejected record as malformed")
	}
	return &ingressv1.SendAck{Seq: res.Seq, Dup: res.Dup}, nil
}
