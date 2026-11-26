// Package profileclient 把 ProfileService 包成 gateway.Profiles。
//
// 与 convclient/readclient 对称:ProfileService 注册在和 IngressService 相同的
// gRPC server 上,从已有连接 NewFromConn 即可,不另建连接。
//
// 生成的 client 方法带 grpc.CallOption 变参,与网关的窄接口(不带变参)不匹配;
// 这一层就是那个适配,顺便让"资料查询"在装配处与其他下游保持同一种形状。
package profileclient

import (
	"context"

	"google.golang.org/grpc"

	profilev1 "github.com/plsenp/linkx/proto/linkx/profile/v1"
)

type Client struct {
	conn *grpc.ClientConn
	svc  profilev1.ProfileServiceClient
}

// NewFromConn 复用已有连接。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, svc: profilev1.NewProfileServiceClient(conn)}
}

func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) Conn() *grpc.ClientConn { return c.conn }

func (c *Client) BatchGetProfiles(ctx context.Context, req *profilev1.BatchGetProfilesRequest) (*profilev1.BatchGetProfilesResponse, error) {
	return c.svc.BatchGetProfiles(ctx, req)
}
