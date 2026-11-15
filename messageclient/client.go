// Package messageclient 把 MessageService 包成 gateway.Sender。
//
// 它是形态 A 与形态 B 共用的那一段:gateway 只认识地址,不知道对面是 core 进程
// (ingress + sequencer + store + pusher)还是独立的 ingress 服务。
package messageclient

import (
	"context"
	"fmt"
	"strconv"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/plsenp/linkx/deliver"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	messagev1 "github.com/plsenp/linkx/proto/linkx/message/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  messagev1.MessageServiceClient
}

// Dial 建立到消息服务的连接。默认走明文(内网);要 mTLS 就自己传 DialOption。
func Dial(addr string, opts ...grpc.DialOption) (*Client, error) {
	if len(opts) == 0 {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("messageclient: dial %s: %w", addr, err)
	}
	return NewFromConn(conn), nil
}

func (c *Client) Close() error { return c.conn.Close() }

// NewFromConn 用已有连接构造 Client。测试用 bufconn 注入时走这里,
// 生产用 Dial。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, svc: messagev1.NewMessageServiceClient(conn)}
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
		return deliver.Result{}, fmt.Errorf("messageclient: invalid sender %q", m.Sender)
	}

	resp, err := c.svc.Send(ctx, &messagev1.SendRequest{
		Uid:  uid,
		Conv: m.Conv,
		Cmid: m.Cmid,
		Body: m.Body,
	})
	if err != nil {
		return deliver.Result{}, err
	}

	switch r := resp.GetResult().(type) {
	case *messagev1.SendResponse_Ok:
		return deliver.Result{Seq: r.Ok.GetSeq(), Dup: r.Ok.GetDup()}, nil
	case *messagev1.SendResponse_Error:
		return deliver.Result{Busi: &deliver.BusiError{
			Code: int32(busiToGatewayCode(r.Error.GetCode())),
			Msg:  r.Error.GetMsg(),
		}}, nil
	default:
		// 服务端返回了空 oneof:协议实现有 bug,按可重试的传输错误处理。
		return deliver.Result{}, fmt.Errorf("messageclient: empty SendResponse")
	}
}

// busiToGatewayCode 把消息服务的业务码翻译成网关协议的错误码。
// 映射放在 client 而不是 gateway 包:gateway 不应该知道 MessageService 的枚举。
func busiToGatewayCode(c messagev1.BusiCode) gatewayv1.ErrorCode {
	switch c {
	case messagev1.BusiCode_BUSI_CODE_NOT_IN_GROUP:
		return gatewayv1.ErrorCode_ERROR_CODE_NOT_IN_GROUP
	case messagev1.BusiCode_BUSI_CODE_MUTED:
		return gatewayv1.ErrorCode_ERROR_CODE_MUTED
	case messagev1.BusiCode_BUSI_CODE_BLOCKED:
		return gatewayv1.ErrorCode_ERROR_CODE_BLOCKED
	case messagev1.BusiCode_BUSI_CODE_CONV_NOT_FOUND:
		return gatewayv1.ErrorCode_ERROR_CODE_CONV_NOT_FOUND
	default:
		return gatewayv1.ErrorCode_ERROR_CODE_BAD_REQUEST
	}
}
