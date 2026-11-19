// Package convclient 把 ConvService 包成 gateway.Convs。
//
// 与 readclient 对称,而且共用同一条连接:ConvService 注册在与 IngressService
// 相同的 gRPC server 上(形态 A 的 core、形态 B 的 ingress),从已有连接
// NewFromConn 即可 —— 各建一条只是把同一个 TCP 维护两遍。
//
// 四个方法直接转发,错误原样透传 —— 由网关把 status code 翻成错误帧。
// 不在这一层翻译:「群主不能退群该显示成什么」是网关协议的事,
// client 只负责搬字节。
package convclient

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  convv1.ConvServiceClient
}

// Dial 建立到会话服务的连接。默认明文(内网);要 mTLS 就自己传 DialOption。
func Dial(addr string, opts ...grpc.DialOption) (*Client, error) {
	// 明文在前、调用方的选项在后:后者覆盖前者。不能写成「opts 为空才补」,
	// 否则传了鉴权拦截器就没有传输凭证了。
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("convclient: dial %s: %w", addr, err)
	}
	return NewFromConn(conn), nil
}

// NewFromConn 复用已有连接。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, svc: convv1.NewConvServiceClient(conn)}
}

func (c *Client) Close() error { return c.conn.Close() }

// Conn 暴露底层连接。会话服务与 ingress 同进程,同一连接还能复用给别的包。
func (c *Client) Conn() *grpc.ClientConn { return c.conn }

func (c *Client) CreateConv(ctx context.Context, req *convv1.CreateConvRequest) (*convv1.CreateConvResponse, error) {
	return c.svc.CreateConv(ctx, req)
}

func (c *Client) AddMember(ctx context.Context, req *convv1.AddMemberRequest) (*convv1.AddMemberResponse, error) {
	return c.svc.AddMember(ctx, req)
}

func (c *Client) RemoveMember(ctx context.Context, req *convv1.RemoveMemberRequest) (*convv1.RemoveMemberResponse, error) {
	return c.svc.RemoveMember(ctx, req)
}

func (c *Client) DissolveConv(ctx context.Context, req *convv1.DissolveConvRequest) (*convv1.DissolveConvResponse, error) {
	return c.svc.DissolveConv(ctx, req)
}
