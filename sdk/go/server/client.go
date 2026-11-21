// Package server 是**可信后端**(OA、业务服务、bot)接入 linkx 的 Go SDK。
//
// 它只做三件事:
//
//   - 用调用方令牌(caller)建立到 core/ingress 的 gRPC 连接;
//   - 把 SendAsService / Conv / History / Read 的常用调用包成带类型的 Go 方法;
//   - 把 gRPC status 与业务拒绝(oneof BusiError)分成两类错误,方便调用方
//     决定"退避重试"还是"提示用户"。
//
// 它不是给终端用的:没有长连接、没有本地状态机,长连接/同步在 Rust 内核里。
// 也**不包含管理接口**(AdminService)——管理能力走独立端口与独立令牌,见
// internal/adminclient。
package server

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

const (
	// HeaderCaller / HeaderToken 必须与服务端 internal/caller 完全一致。
	// 这是私有部署的线上契约,不是随意起的键名;e2e 有测试钉住。
	HeaderCaller = "x-linkx-caller"
	HeaderToken  = "x-linkx-token"

	defaultDialTimeout = 5 * time.Second
)

// Caller 是这个服务在 linkx 侧的身份。
//
// 服务端是 default-deny:没配白名单的令牌调用一律 Unauthenticated。
// Name 用于日志与白名单查找,Token 是共享密钥;一个服务一把,不要复用。
type Caller struct {
	Name  string
	Token string
}

// Options 是 Dial 的配置。
type Options struct {
	// Addr 是 core/ingress 的 gRPC 地址,如 "127.0.0.1:9090"。
	Addr string
	// Caller 必填:没有身份就不拨号(SDK 不提供"匿名调用"这个选项)。
	Caller Caller
	// DialTimeout 是等待首个 Ready 的上限,默认 5s。
	DialTimeout time.Duration
	// TLS 非 nil 时用 TLS 连接;nil 表示明文(仅限内网)。
	TLS *tls.Config
	// DialOptions 用于测试注入(bufconn 等);非空时**替换**默认 transport
	// credentials,调用方负责自己带上 credentials。caller 元数据拦截器仍会追加。
	DialOptions []grpc.DialOption
}

// Client 是并发安全的 gRPC 客户端集合。
type Client struct {
	conn    *grpc.ClientConn
	ingress ingressv1.IngressServiceClient
	conv    convv1.ConvServiceClient
	history historyv1.HistoryServiceClient
	read    readv1.ReadServiceClient
}

// Dial 建立连接并等待 Ready。上下文取消/超时返回错误。
func Dial(ctx context.Context, opts Options) (*Client, error) {
	if opts.Addr == "" {
		return nil, errors.New("linkx/server: Addr 不能为空")
	}
	if opts.Caller.Name == "" || opts.Caller.Token == "" {
		return nil, errors.New("linkx/server: Caller.Name/Caller.Token 不能为空(服务端 default-deny,匿名调用没有意义)")
	}

	dialOpts := make([]grpc.DialOption, 0, len(opts.DialOptions)+3)
	if len(opts.DialOptions) > 0 {
		dialOpts = append(dialOpts, opts.DialOptions...)
	} else if opts.TLS != nil {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(opts.TLS)))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	dialOpts = append(dialOpts,
		grpc.WithChainUnaryInterceptor(callerUnaryInterceptor(opts.Caller)),
		grpc.WithChainStreamInterceptor(callerStreamInterceptor(opts.Caller)),
	)

	conn, err := grpc.NewClient(opts.Addr, dialOpts...)
	if err != nil {
		return nil, fmt.Errorf("linkx/server: 建立连接 %s: %w", opts.Addr, err)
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

// NewFromConn 用已有连接构造 Client(测试/自定义拨号用)。
func NewFromConn(conn *grpc.ClientConn) *Client {
	return &Client{
		conn:    conn,
		ingress: ingressv1.NewIngressServiceClient(conn),
		conv:    convv1.NewConvServiceClient(conn),
		history: historyv1.NewHistoryServiceClient(conn),
		read:    readv1.NewReadServiceClient(conn),
	}
}

// Close 关闭底层连接。
func (c *Client) Close() error { return c.conn.Close() }

// Ingress / Conv / History / Read 暴露生成的客户端,用于 SDK 尚未封装的新 RPC。
func (c *Client) Ingress() ingressv1.IngressServiceClient { return c.ingress }
func (c *Client) Conv() convv1.ConvServiceClient          { return c.conv }
func (c *Client) History() historyv1.HistoryServiceClient { return c.history }
func (c *Client) Read() readv1.ReadServiceClient          { return c.read }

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
			return fmt.Errorf("linkx/server: 连接未就绪(state=%s): %w", state, ctx.Err())
		}
	}
}

func callerUnaryInterceptor(cal Caller) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		inv grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return inv(attachCaller(ctx, cal), method, req, reply, cc, opts...)
	}
}

func callerStreamInterceptor(cal Caller) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return streamer(attachCaller(ctx, cal), desc, cc, method, opts...)
	}
}

// attachCaller 与 internal/caller.DialOptions 的行为逐字节一致:
// 每个 RPC 都带 x-linkx-caller / x-linkx-token,而不是让调用方逐个方法自己传。
func attachCaller(ctx context.Context, cal Caller) context.Context {
	return metadata.AppendToOutgoingContext(ctx, HeaderCaller, cal.Name, HeaderToken, cal.Token)
}
