// Package readclient 把 ReadService 包成 gateway 的已读位置依赖。
//
// 与 historyclient 对称,而且和它共用同一条连接:两者都在 core 进程上
// (形态 A)或同一套服务里(形态 B),各建一条只是把同一个 TCP 维护两遍。
package readclient

import (
	"context"
	"google.golang.org/grpc"

	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  readv1.ReadServiceClient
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
