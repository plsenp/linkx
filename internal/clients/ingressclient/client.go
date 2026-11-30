// Package ingressclient 把 IngressService 包成 gateway.Sender。
//
// gateway 只认识地址,不知道对面是 core 进程(形态 A)还是独立 ingress 服务
// (形态 B)。
package ingressclient

import (
	"context"
	"fmt"
	"strconv"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/deliver"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  ingressv1.IngressServiceClient
}

// Dial 建立到 ingress 的连接。默认走明文(内网);要 mTLS 就自己传 DialOption,
// 它会覆盖下面这条默认值。
//
// 不能写成「opts 为空才补传输凭证」:调用方一旦传了鉴权拦截器(非空 opts),
// 传输凭证就没人补了,连接建不起来,而报错是 "no transport security set",
// 与真正的原因(少了一个 DialOption)毫无关系。
func Dial(addr string, opts ...grpc.DialOption) (*Client, error) {
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	opts = append(opts, app.DialOptions()...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("ingressclient: dial %s: %w", addr, err)
	}
	return NewFromConn(conn), nil
}

func (c *Client) Close() error { return c.conn.Close() }

// Conn 暴露底层连接,供同一进程复用给别的服务。
//
// 网关同时要用 IngressService 和 HistoryService,而两者在同一个 core 进程上
// (形态 A)。为它们各建一条连接等于把同一个 TCP 连接维护两遍 —— 连接数、
// 重连状态、keepalive 都会有两份。
//
// 不要用它去 Close:生命周期归本 Client。
func (c *Client) Conn() *grpc.ClientConn { return c.conn }

// NewFromConn 用已有连接构造 Client。测试用 bufconn 注入时走这里,生产用 Dial。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, svc: ingressv1.NewIngressServiceClient(conn)}
}

// Send 实现 gateway.Sender。
//
// 三类结果分别映射:
//   - SendResponse.ok      → Result{Seq, Dup}
//   - SendResponse.error   → Result{Busi},handler 回业务错误码,不重试
//   - gRPC 非 nil error    → 原样返回,handler 回 timeout/internal 并关连接
func (c *Client) Send(ctx context.Context, m deliver.Outbound) (deliver.Result, error) {
	uid, err := strconv.ParseInt(m.Sender, 10, 64)
	if err != nil {
		return deliver.Result{}, fmt.Errorf("ingressclient: invalid sender %q", m.Sender)
	}

	resp, err := c.svc.Send(ctx, &ingressv1.SendRequest{
		Uid:    uid,
		Device: m.Device,
		Conv:   m.Conv,
		Cmid:   m.Cmid,
		Body:   m.Body,
	})
	if err != nil {
		return deliver.Result{}, err
	}

	switch r := resp.GetResult().(type) {
	case *ingressv1.SendResponse_Ok:
		return deliver.Result{Seq: r.Ok.GetSeq(), Dup: r.Ok.GetDup()}, nil
	case *ingressv1.SendResponse_Error:
		return deliver.Result{Busi: &deliver.BusiError{
			Code: int32(busiToGatewayCode(r.Error.GetCode())),
			Msg:  r.Error.GetMsg(),
		}}, nil
	default:
		// 服务端返回了空 oneof:协议实现有 bug,按可重试的传输错误处理。
		return deliver.Result{}, fmt.Errorf("ingressclient: empty SendResponse")
	}
}

// Revoke 实现 gateway.Revoker。
//
// 三类结果的映射与 Send 相同。注意服务端的「目标还没落库」是 gRPC
// Unavailable(可重试),不是业务拒绝 —— 网关拿到它回 TIMEOUT,客户端
// 用同一个 cmid 重发是安全的。
func (c *Client) Revoke(ctx context.Context, m deliver.Revoke) (deliver.Result, error) {
	uid, err := strconv.ParseInt(m.Sender, 10, 64)
	if err != nil {
		return deliver.Result{}, fmt.Errorf("ingressclient: invalid sender %q", m.Sender)
	}

	resp, err := c.svc.Revoke(ctx, &ingressv1.RevokeRequest{
		Uid:       uid,
		Device:    m.Device,
		Conv:      m.Conv,
		Cmid:      m.Cmid,
		TargetSeq: m.TargetSeq,
	})
	if err != nil {
		return deliver.Result{}, err
	}

	switch r := resp.GetResult().(type) {
	case *ingressv1.RevokeResponse_Ok:
		return deliver.Result{Seq: r.Ok.GetSeq(), Dup: r.Ok.GetDup()}, nil
	case *ingressv1.RevokeResponse_Error:
		return deliver.Result{Busi: &deliver.BusiError{
			Code: int32(busiToGatewayCode(r.Error.GetCode())),
			Msg:  r.Error.GetMsg(),
		}}, nil
	default:
		return deliver.Result{}, fmt.Errorf("ingressclient: empty RevokeResponse")
	}
}

// AdminRevoke 是管理后台的撤回入口。调用方必须持有管理端令牌
// (见 internal/caller),否则服务端返回 PermissionDenied。
func (c *Client) AdminRevoke(ctx context.Context, m deliver.AdminRevoke) (deliver.Result, error) {
	resp, err := c.svc.AdminRevoke(ctx, &ingressv1.AdminRevokeRequest{
		Conv:        m.Conv,
		TargetSeq:   m.TargetSeq,
		OperatorUid: m.OperatorUID,
		Cmid:        m.Cmid,
		Reason:      m.Reason,
		CaseRef:     m.CaseRef,
	})
	if err != nil {
		return deliver.Result{}, err
	}

	switch r := resp.GetResult().(type) {
	case *ingressv1.AdminRevokeResponse_Ok:
		return deliver.Result{Seq: r.Ok.GetSeq(), Dup: r.Ok.GetDup()}, nil
	case *ingressv1.AdminRevokeResponse_Error:
		return deliver.Result{Busi: &deliver.BusiError{
			Code: int32(busiToGatewayCode(r.Error.GetCode())),
			Msg:  r.Error.GetMsg(),
		}}, nil
	default:
		return deliver.Result{}, fmt.Errorf("ingressclient: empty AdminRevokeResponse")
	}
}

// SendAsService 以服务身份写入一条消息。调用方必须持有对应的服务令牌
// (见 internal/caller):as_uid 能不能用、内容类型能不能写,都由那侧的
// 配置决定,这里的参数只是「请求声称的身份」。
//
// 三类结果的映射与 Send 相同。
func (c *Client) SendAsService(ctx context.Context, m deliver.ServiceSend) (deliver.Result, error) {
	resp, err := c.svc.SendAsService(ctx, &ingressv1.SendAsServiceRequest{
		AsUid:  m.AsUID,
		Device: m.Device,
		Conv:   m.Conv,
		Cmid:   m.Cmid,
		Body:   m.Body,
	})
	if err != nil {
		return deliver.Result{}, err
	}

	switch r := resp.GetResult().(type) {
	case *ingressv1.SendAsServiceResponse_Ok:
		return deliver.Result{Seq: r.Ok.GetSeq(), Dup: r.Ok.GetDup()}, nil
	case *ingressv1.SendAsServiceResponse_Error:
		return deliver.Result{Busi: &deliver.BusiError{
			Code: int32(busiToGatewayCode(r.Error.GetCode())),
			Msg:  r.Error.GetMsg(),
		}}, nil
	default:
		return deliver.Result{}, fmt.Errorf("ingressclient: empty SendAsServiceResponse")
	}
}

// busiToGatewayCode 把 ingress 的业务码翻译成网关协议的错误码。
// 映射放在 client 而不是 gateway 包:gateway 不应该知道 IngressService 的枚举。
func busiToGatewayCode(c ingressv1.BusiCode) gatewayv1.ErrorCode {
	switch c {
	case ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP:
		return gatewayv1.ErrorCode_ERROR_CODE_NOT_IN_GROUP
	case ingressv1.BusiCode_BUSI_CODE_MUTED:
		return gatewayv1.ErrorCode_ERROR_CODE_MUTED
	case ingressv1.BusiCode_BUSI_CODE_BLOCKED:
		return gatewayv1.ErrorCode_ERROR_CODE_BLOCKED
	case ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND:
		return gatewayv1.ErrorCode_ERROR_CODE_CONV_NOT_FOUND
	case ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED:
		return gatewayv1.ErrorCode_ERROR_CODE_CONTENT_REJECTED
	case ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED:
		return gatewayv1.ErrorCode_ERROR_CODE_REVOKE_DENIED
	case ingressv1.BusiCode_BUSI_CODE_REVOKE_EXPIRED:
		return gatewayv1.ErrorCode_ERROR_CODE_REVOKE_EXPIRED
	case ingressv1.BusiCode_BUSI_CODE_REVOKE_NOT_FOUND:
		// 后台专用:目标不在热区。「不存在/已过期」在网关协议里已经有码,
		// 不再加一个只有管理端会看到的枚举。
		return gatewayv1.ErrorCode_ERROR_CODE_NOT_FOUND
	default:
		// 新增 BusiCode 忘了在这里加映射时会落到 BAD_REQUEST,而 BAD_REQUEST
		// 的语义是「报文畸形,升级客户端」—— 对「内容不合规,改一下再发」
		// 是错的提示。TestEveryBusiCodeHasMapping 会拦住这种遗漏。
		return gatewayv1.ErrorCode_ERROR_CODE_BAD_REQUEST
	}
}
