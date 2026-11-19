// Package readclient 把 ReadService 包成 gateway 的已读位置依赖。
//
// 与 historyclient 对称,而且和它共用同一条连接:两者都在 core 进程上
// (形态 A)或同一套服务里(形态 B),各建一条只是把同一个 TCP 维护两遍。
package readclient

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  readv1.ReadServiceClient
}

// Dial 建立到已读服务的连接。默认明文(内网);要 mTLS 就自己传 DialOption。
func Dial(addr string, opts ...grpc.DialOption) (*Client, error) {
	// 明文在前、调用方的选项在后:后者覆盖前者。不能写成「opts 为空才补」,
	// 否则传了鉴权拦截器就没有传输凭证了。
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("readclient: dial %s: %w", addr, err)
	}
	return NewFromConn(conn), nil
}

// NewFromConn 复用已有连接。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, svc: readv1.NewReadServiceClient(conn)}
}

func (c *Client) Close() error { return c.conn.Close() }

// 三个方法直接转发,错误原样透传 —— 由 handler 把 status code 翻成错误帧。
// 不在这一层翻译:「PermissionDenied 该显示成什么」是网关协议的事,
// client 只负责搬字节。

func (c *Client) MarkRead(ctx context.Context, req *readv1.MarkReadRequest) (*readv1.MarkReadResponse, error) {
	return c.svc.MarkRead(ctx, req)
}

func (c *Client) GetReads(ctx context.Context, req *readv1.GetReadsRequest) (*readv1.GetReadsResponse, error) {
	return c.svc.GetReads(ctx, req)
}

func (c *Client) ListDialogs(ctx context.Context, req *readv1.ListDialogsRequest) (*readv1.ListDialogsResponse, error) {
	return c.svc.ListDialogs(ctx, req)
}
