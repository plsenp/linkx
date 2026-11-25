// Package adminclient 是 linkx **管理查询**(AdminService)的 Go 客户端。
//
// 它属于 sdk module(独立发布),但在**独立包**里,不并入 server 包:
//
//   - 独立端口(admin 端口只绑内网/本机),不与用户 RPC 共用暴露面;
//   - 独立令牌(x-admin-token),与服务间调用方令牌(caller)是两套凭据;
//   - 令牌缺失时 Dial 直接失败(fail-closed),不提供"匿名管理"选项。
//
// 放在 sdk 而不是服务端 internal:管理后台 BFF 通常是独立仓库/独立进程,
// Go 的 internal/ 规则不允许它 import 服务端内部包。把它放进公共 module
// 是唯一能让"文档里的用法"真正可用的方式;凭据边界靠上面的独立端口与
// 独立令牌保证,而不是靠包可见性。
package adminclient

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	adminv1 "github.com/plsenp/linkx/proto/linkx/admin/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// HeaderAdminToken 必须与服务端 internal/admin.TokenKey 一致。
const HeaderAdminToken = "x-admin-token"

const defaultDialTimeout = 5 * time.Second

// Options 是 Dial 的配置。
type Options struct {
	Addr        string
	Token       string
	DialTimeout time.Duration
	TLS         *tls.Config
	DialOptions []grpc.DialOption // 测试注入(bufconn);非空时替换默认 credentials
}

// Client 是 AdminService 的并发安全客户端。
type Client struct {
	conn *grpc.ClientConn
	svc  adminv1.AdminServiceClient
}

// Dial 建立连接并等待 Ready。Token 为空直接报错(服务端也是 fail-closed)。
func Dial(ctx context.Context, opts Options) (*Client, error) {
	if opts.Addr == "" {
		return nil, errors.New("linkx/adminclient: Addr 不能为空")
	}
	if opts.Token == "" {
		return nil, errors.New("linkx/adminclient: Token 不能为空(管理端口 fail-closed)")
	}
	dialOpts := make([]grpc.DialOption, 0, len(opts.DialOptions)+2)
	if len(opts.DialOptions) > 0 {
		dialOpts = append(dialOpts, opts.DialOptions...)
	} else if opts.TLS != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(opts.TLS)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	dialOpts = append(dialOpts, grpc.WithChainUnaryInterceptor(tokenInterceptor(opts.Token)))
	conn, err := grpc.NewClient(opts.Addr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("linkx/adminclient: 建立连接 %s: %w", opts.Addr, err)
	}
	c := NewFromConn(conn)
	timeout := opts.DialTimeout
	if timeout <= 0 {
		timeout = defaultDialTimeout
	}
	if err := c.waitReady(ctx, timeout); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return c, nil
}

// NewFromConn 用已有连接构造 Client(测试/自定义拨号)。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{conn: conn, svc: adminv1.NewAdminServiceClient(conn)}
}

// Close 关闭底层连接。
func (c *Client) Close() error { return c.conn.Close() }

// Svc 暴露生成的管理查询客户端,用于 SDK 尚未封装的新 RPC。
func (c *Client) Svc() adminv1.AdminServiceClient { return c.svc }

func (c *Client) waitReady(ctx context.Context, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	c.conn.Connect()
	for {
		state := c.conn.GetState()
		if state == connectivity.Ready {
			return nil
		}
		if !c.conn.WaitForStateChange(ctx, state) {
			return fmt.Errorf("linkx/adminclient: 连接未就绪(state=%s): %w", state, ctx.Err())
		}
	}
}

func tokenInterceptor(token string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		inv grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		ctx = metadata.AppendToOutgoingContext(ctx, HeaderAdminToken, token)
		return inv(ctx, method, req, reply, cc, opts...)
	}
}
