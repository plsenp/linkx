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
	"google.golang.org/grpc"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  convv1.ConvServiceClient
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

func (c *Client) TransferOwner(ctx context.Context, req *convv1.TransferOwnerRequest) (*convv1.TransferOwnerResponse, error) {
	return c.svc.TransferOwner(ctx, req)
}

func (c *Client) DissolveConv(ctx context.Context, req *convv1.DissolveConvRequest) (*convv1.DissolveConvResponse, error) {
	return c.svc.DissolveConv(ctx, req)
}

func (c *Client) UpdateConvInfo(ctx context.Context, req *convv1.UpdateConvInfoRequest) (*convv1.UpdateConvInfoResponse, error) {
	return c.svc.UpdateConvInfo(ctx, req)
}

func (c *Client) ListMembers(ctx context.Context, req *convv1.ListMembersRequest) (*convv1.ListMembersResponse, error) {
	return c.svc.ListMembers(ctx, req)
}
