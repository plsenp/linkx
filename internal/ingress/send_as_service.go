package ingress

import (
	"context"
	"errors"
	"strconv"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/deliver"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// SendAsService 由可信服务以某个 uid 的身份写入一条 Content。
//
// 它是 bot 与通话记录的共同入口:两者在骨架里没有区别,都是「服务端替
// 某人写一条消息」。差别只在调用方配置 —— bot 的 uid 被绑死,通话服务的
// as_uid 任意但只能写 call。把这两件事做成两条 RPC 会得到两个除了名字
// 之外完全相同的函数,以及两处要同步修改的校验。
func (s *Service) SendAsService(ctx context.Context, req *ingressv1.SendAsServiceRequest) (*ingressv1.SendAsServiceResponse, error) {
	// 第一步:调用方身份。没有身份只有两种可能 —— 这个部署没开鉴权,
	// 或者调用方绕过了拦截器。两种都不该能替别人写消息。
	id, ok := caller.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.PermissionDenied,
			"SendAsService requires an authenticated service caller")
	}

	// 第二步:as_uid 的约束。绑了 uid 的调用方只能以自己发言(bot);
	// 没绑的必须靠内容白名单兜底,那条组合已经在启动时被 ValidateInbound
	// 拦住了,所以走到这里的调用方一定有一个可行的授权理由。
	if req.GetAsUid() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "as_uid is required")
	}
	if id.UID > 0 && req.GetAsUid() != id.UID {
		// 不告诉调用方「你绑定的是谁」—— 那是在替攻击者做侦察。
		return nil, status.Errorf(codes.PermissionDenied,
			"caller %q may only send as its bound uid", id.Name)
	}
	if req.GetConv() == "" || req.GetCmid() == "" {
		return nil, status.Error(codes.InvalidArgument, "conv and cmid are required")
	}

	// 第三步:解码。与 Send 相同 —— 校验的对象就是解出来的 Content。
	var content msgv1.Content
	if err := proto.Unmarshal(req.GetBody(), &content); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "body is not a valid Content: %v", err)
	}
	if content.GetBody() == nil {
		return nil, status.Error(codes.InvalidArgument, "body has no content type")
	}

	// 第四步:内容白名单。它比成员校验更靠前,因为它是「你有没有资格做这件事」,
	// 而不是「这条消息能不能发」—— 一个只能写 call 的服务不该靠「恰好不是
	// 群成员」来发现自己发错了请求。
	kind := ContentKind(&content)
	if !id.AllowsContent(kind) {
		return nil, status.Errorf(codes.PermissionDenied,
			"caller %q may not send content type %q", id.Name, kind)
	}

	// 第五步:业务校验与投递。与 Send 走完全相同的路径 —— bot 在
	// conv_member 里就是一行普通记录,该禁言就禁言。为 bot 开特例会让
	// 「bot 能不能发」变成一套只有它自己走的判断。
	ack, err := s.deliverContent(ctx, envelopeOfService(req), req.GetBody())
	if err != nil {
		var rej *BusiRejection
		if errors.As(err, &rej) {
			return &ingressv1.SendAsServiceResponse{
				Result: &ingressv1.SendAsServiceResponse_Error{Error: &ingressv1.BusiError{
					Code: rej.Code,
					Msg:  rej.Msg,
				}},
			}, nil
		}
		return nil, err
	}
	return &ingressv1.SendAsServiceResponse{
		Result: &ingressv1.SendAsServiceResponse_Ok{Ok: ack},
	}, nil
}

// deliverContent 是 Send 与 SendAsService 的共同主体:解码后的校验 → 投递。
//
// body 原样传下去,不重新 marshal:未知字段会丢,而且字节一变「同一条消息」
// 在链路上就有两种表示,排查时对不上。
//
// 返回的 error 可能是 *BusiRejection(由调用方翻成 Response.error),
// 也可能已经是 gRPC status(传输/内部故障,可直接返回)。
func (s *Service) deliverContent(ctx context.Context, env Envelope, body []byte) (*ingressv1.SendAck, error) {
	var content msgv1.Content
	if err := proto.Unmarshal(body, &content); err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "body is not a valid Content: %v", err)
	}
	if content.GetBody() == nil {
		return nil, status.Error(codes.InvalidArgument, "body has no content type")
	}

	if s.v != nil {
		if err := s.v.Validate(ctx, env, &content); err != nil {
			var rej *BusiRejection
			if errors.As(err, &rej) {
				return nil, rej
			}
			// 校验组件自身故障:校验发生在写 raw 之前,确定未写。
			// 用 FailedPrecondition 让网关回可重试错误并保持连接 ——
			// PG 抖一下不该把所有在途连接打断(那会放大成重连风暴)。
			return nil, status.Errorf(codes.FailedPrecondition, "validate (not written): %v", err)
		}
	}

	return s.deliver(ctx, deliverOutbound(env, body))
}

// deliverOutbound 把信封翻成投递结构。device 与 cmid 原样带下去 ——
// cmid 是幂等键,丢了就等于去重失效,重试会产生第二条消息。
func deliverOutbound(env Envelope, body []byte) deliver.Outbound {
	return deliver.Outbound{
		Conv:   env.Conv,
		Sender: strconv.FormatInt(env.UID, 10),
		Device: env.Device,
		Cmid:   env.Cmid,
		Body:   body,
	}
}
