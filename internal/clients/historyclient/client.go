// Package historyclient 把 HistoryService 包成 gateway 的历史查询依赖。
//
// 与 ingressclient 对称:那个是上行写入,这个是读取。
package historyclient

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/plsenp/linkx/internal/app"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  historyv1.HistoryServiceClient
}

// Dial 建立到历史服务的连接。默认明文(内网);要 mTLS 就自己传 DialOption。
//
// 选项合并语义与 ingressclient/convclient 一致:明文在前、调用方在后。
// 不要写成「opts 为空才补」—— 那样传了鉴权拦截器就没有传输凭证。
func Dial(addr string, opts ...grpc.DialOption) (*Client, error) {
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	opts = append(opts, app.DialOptions()...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("historyclient: dial %s: %w", addr, err)
	}
	return NewFromConn(conn), nil
}

// NewFromConn 复用已有连接。
//
// 网关同时要用 IngressService 和 HistoryService,两者在同一个 core 进程上
// (形态 A)或同一套服务里(形态 B)。为它们各建一条连接等于把同一个 TCP
// 连接维护两遍。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, svc: historyv1.NewHistoryServiceClient(conn)}
}

func (c *Client) Close() error { return c.conn.Close() }

// List 实现 gateway.History。错误原样透传,由 handler 决定映射成哪个错误码。
func (c *Client) List(ctx context.Context, req *historyv1.ListRequest) (*historyv1.ListResponse, error) {
	resp, err := c.svc.List(ctx, req)
	if err != nil {
		return nil, err
	}
	return resp, nil
}

// CreateExport 实现 gateway.Exports。
func (c *Client) CreateExport(ctx context.Context, req *historyv1.CreateExportRequest) (*historyv1.CreateExportResponse, error) {
	return c.svc.CreateExport(ctx, req)
}

// GetExport 实现 gateway.Exports。
func (c *Client) GetExport(ctx context.Context, req *historyv1.GetExportRequest) (*historyv1.GetExportResponse, error) {
	return c.svc.GetExport(ctx, req)
}

// RefreshExport 实现 gateway.Exports。
func (c *Client) RefreshExport(ctx context.Context, req *historyv1.RefreshExportRequest) (*historyv1.RefreshExportResponse, error) {
	return c.svc.RefreshExport(ctx, req)
}
