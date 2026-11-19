// Package caller 是服务间调用的身份层。
//
// 它解决一个具体问题:`IngressService` 的 `uid` 由网关填,而「谁是网关」
// 在此之前没有任何机制能回答。任何能连上 `:9090` 的进程都能:
//
//   - 以任意 uid 调 `Send` → 消息进流、拿到 seq、被推送、被存储
//   - 调 `AdminRevoke` → 删掉任何人的消息
//   - 以任意 `actor_uid` 调 `ConvService` → 建群、踢人、封号
//
// 只做阶段一(令牌 + 调用方白名单),不做 mTLS:证书轮换、CA 管理、开发
// 环境配置都是成本。换 mTLS 时这个包的契约(身份在 ctx 里、调用方按名字
// 授权)完全不变,换的只是令牌怎么传。
//
// 三个设计上的选择,都不是默认值:
//
//  1. **默认拒绝。** 没配 `callers` 的服务端拒绝一切调用,而不是放行。
//     放行是最危险的方向:漏配一张表就变成「内网通即有权」。
//  2. **不区分「调用方不存在」和「令牌不对」。** 两者都返回 Unauthenticated,
//     否则可以枚举有哪些服务接进来了。
//  3. **令牌用常量时间比较。** 普通 `==` 会在第一个不同的字节上返回,
//     逐字节计时能猜出令牌。
package caller

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	// HeaderName / HeaderToken 是 gRPC metadata 里的键。小写是 HTTP/2 的要求。
	HeaderName  = "x-linkx-caller"
	HeaderToken = "x-linkx-token"
)

// Entry 是一个允许连进来的调用方。
type Entry struct {
	// Token 是共享密钥。每个调用方一把,不共用 —— 共用的话吊销一个就等于
	// 吊销全部,而你会因为怕麻烦而不吊销。
	Token string `json:"token"`
	// Admin 标记它是否可以执行最高权限的 RPC(目前只有 AdminRevoke)。
	//
	// 与 Allow 分开是刻意的冗余:Allow 是「能调哪些方法」,Admin 是
	// 「是不是管理端」。把 Allow 配成 "*" 时,Admin 仍然拦得住 —— 这是
	// 唯一一条配错了会变成「删任何人的消息」的路径。
	Admin bool `json:"admin"`
	// Allow 是允许调用的完整方法名,如
	// "/linkx.ingress.v1.IngressService/Send"。
	//
	// 支持两种通配:整串 "*" 表示全部;以 "*" 结尾表示前缀,
	// 如 "/linkx.conv.v1.ConvService/*"。
	Allow []string `json:"allow"`

	// UID 是绑定的用户身份。配了它,这个调用方在 SendAsService 里只能以
	// 这个 uid 发言(bot 就是这种:一个服务一个 bot 账号)。
	//
	// 不配(0)表示不绑定 —— 此时它可以用任意 as_uid,但那必须由 Content
	// 白名单来兜底,否则等于「持有令牌就能冒充任何人」。这个组合会被
	// ValidateInbound 拒绝。
	UID int64 `json:"uid"`

	// Content 是这个调用方允许写入的正文类型,取 Content 的 oneof 分支名:
	// "text" / "image" / "call" / ... ;"*" 表示全部。
	//
	// 空表示不许调 SendAsService。这个默认值的意义在于:网关、pusher、
	// 管理端的令牌都不该能替别人写消息,而它们不配这个字段就自动没有
	// 这个能力 —— 不需要谁记得去关掉。
	Content []string `json:"content"`
}

// Config 是「调用方名字 → 凭据与授权」。名字在日志和 ctx 里出现,
// 取服务名而不是实例名(pusher 有多个副本,它们该是同一个调用方)。
type Config map[string]Entry

// Client 是一个服务作为**调用方**时用的凭据。
type Client struct {
	Name  string `json:"name"`
	Token string `json:"token"`
}

// Settings 是配置文件里的 auth 块。三个服务共用同一个形状 ——
// 运维不该记三套键名,而键名记错的表现是「鉴权悄悄没生效」。
type Settings struct {
	// Enabled 指针:不配按「开」处理。漏配一张表就变成「内网通即有权」,
	// 那是最危险的方向。
	Enabled *bool `json:"enabled"`
	// Self 是出站凭据:这个服务调别人时用它。不调下游的服务留空。
	Self Client `json:"self"`
	// Callers 是入站白名单。
	Callers Config `json:"callers"`
}

// On 表示鉴权是否开启。零值(没配 auth 块)按开启处理。
func (s Settings) On() bool { return s.Enabled == nil || *s.Enabled }

// ValidateInbound 检查入站配置:开着鉴权就必须有白名单。
//
// 空表 + 开启 = 拒绝一切调用。这个组合几乎总是漏配,而不是本意,
// 所以宁可在启动时报错,也不要让服务「起来了一问三不知」。
//
// 还有一条**危险组合**必须在启动时拦住:没绑 uid 却允许任意内容。
// 那等于「持有这把令牌就能以任何人的身份发任何消息」,与不做鉴权没有
// 区别 —— 而它的配置看起来很正常,不会有人在 review 时注意到。
func (s Settings) ValidateInbound() error {
	if !s.On() {
		return nil
	}
	if len(s.Callers) == 0 {
		return errors.New("auth.callers 不能为空:开着鉴权但没有配置任何调用方")
	}
	for name, e := range s.Callers {
		if name == "" {
			return errors.New("auth.callers 里有空名字")
		}
		if e.Token == "" {
			return fmt.Errorf("auth.callers.%s.token 不能为空", name)
		}
		if len(e.Allow) == 0 {
			return fmt.Errorf("auth.callers.%s.allow 不能为空", name)
		}
		if e.UID < 0 {
			return fmt.Errorf("auth.callers.%s.uid 不能为负数", name)
		}
		for _, c := range e.Content {
			if c == "" {
				return fmt.Errorf("auth.callers.%s.content 里有空名字", name)
			}
		}
		if e.UID == 0 && e.allowsContent("*") {
			return fmt.Errorf("auth.callers.%s: 没绑 uid 却允许任意 content,等于可以冒充任何人发消息。"+
				"要么配 uid 绑定身份,要么把 content 收窄到具体类型(如 [\"call\"])", name)
		}
	}
	return nil
}

// ValidateOutbound 检查出站凭据。要调下游的服务必须配。
func (s Settings) ValidateOutbound() error {
	if !s.On() {
		return nil
	}
	if s.Self.Name == "" || s.Self.Token == "" {
		return errors.New("auth.self 不能为空:这个服务要作为调用方连下游")
	}
	return nil
}

// Identity 是校验通过后的调用方身份,由拦截器放进 ctx。
type Identity struct {
	Name  string
	Admin bool
	// UID 是绑定的身份,0 表示未绑定。见 Entry.UID。
	UID int64
	// Content 是允许写入的正文类型。见 Entry.Content。
	Content []string
}

// AllowsContent 判断这个调用方能不能写入某一种正文。
//
// 空列表一律拒绝 —— 这是默认值的意义:「没配」等于「不能写」,
// 而不是「没配等于全都能写」。
func (id Identity) AllowsContent(kind string) bool {
	for _, c := range id.Content {
		if c == "*" || c == kind {
			return true
		}
	}
	return false
}

type ctxKey struct{}

// NewContext 把身份放进 ctx。只该由拦截器调用;测试用它注入。
func NewContext(ctx context.Context, id Identity) context.Context {
	return context.WithValue(ctx, ctxKey{}, id)
}

// FromContext 取调用方身份。第二个返回值 false 表示没有身份
// —— 调用方没走拦截器,或者这个部署没启用鉴权。
func FromContext(ctx context.Context) (Identity, bool) {
	id, ok := ctx.Value(ctxKey{}).(Identity)
	return id, ok
}

// IsAdmin 判断调用方是不是管理端。
func IsAdmin(ctx context.Context) bool {
	id, ok := FromContext(ctx)
	return ok && id.Admin
}

// Unary 是服务端的一元拦截器。
//
// 顺序:有没有凭据 → 认不认识这个调用方 → 令牌对不对 → 这个 RPC 允不允许。
// 前两步合并成一个 Unauthenticated:分开报错等于告诉扫描者「这个服务存在」。
func (c Config) Unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		id, err := c.authenticate(ctx, info.FullMethod)
		if err != nil {
			return nil, err
		}
		return next(NewContext(ctx, id), req)
	}
}

// Stream 是服务端的流拦截器。
//
// 现在没有流式 RPC,但它必须装上:否则将来加一个流式 RPC 时,那个 RPC
// 会绕过整个鉴权层,而没有任何东西会报错。
func (c Config) Stream() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		id, err := c.authenticate(ss.Context(), info.FullMethod)
		if err != nil {
			return err
		}
		return next(srv, &streamWithCtx{ServerStream: ss, ctx: NewContext(ss.Context(), id)})
	}
}

func (c Config) authenticate(ctx context.Context, method string) (Identity, error) {
	name, token, ok := fromMetadata(ctx)
	if !ok {
		return Identity{}, status.Error(codes.Unauthenticated, "caller identity is required")
	}
	e, known := c[name]
	// 未知调用方也走一次比较,让耗时与「已知但令牌错」一致。
	// 未知名取零值 Entry,Token 为空串 —— 而空令牌在 fromMetadata 就被拒了。
	if subtle.ConstantTimeCompare([]byte(e.Token), []byte(token)) != 1 || !known {
		return Identity{}, status.Error(codes.Unauthenticated, "invalid caller credentials")
	}
	if !e.allows(method) {
		// 认证过了才知道「你不该调这个」,所以这里是 PermissionDenied
		// 而不是 Unauthenticated —— 前者对排障有用,也不泄露新信息。
		return Identity{}, status.Errorf(codes.PermissionDenied,
			"caller %q may not call %s", name, method)
	}
	return Identity{Name: name, Admin: e.Admin, UID: e.UID, Content: e.Content}, nil
}

func (e Entry) allows(method string) bool {
	for _, p := range e.Allow {
		switch {
		case p == "*", p == method:
			return true
		case strings.HasSuffix(p, "*") && strings.HasPrefix(method, strings.TrimSuffix(p, "*")):
			return true
		}
	}
	return false
}

// allowsContent 是给 ValidateInbound 用的:它判断配置里有没有那个通配。
func (e Entry) allowsContent(kind string) bool {
	for _, c := range e.Content {
		if c == "*" || c == kind {
			return true
		}
	}
	return false
}

func fromMetadata(ctx context.Context) (name, token string, ok bool) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", "", false
	}
	n := md.Get(HeaderName)
	t := md.Get(HeaderToken)
	if len(n) == 0 || len(t) == 0 || n[0] == "" || t[0] == "" {
		return "", "", false
	}
	return n[0], t[0], true
}

// ServerOptions 返回服务端该装的拦截器。鉴权关闭时返回 nil,
// 调用方照样写 grpc.NewServer(cfg.Auth.ServerOptions()...)。
func (s Settings) ServerOptions() []grpc.ServerOption {
	if !s.On() {
		return nil
	}
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(s.Callers.Unary()),
		grpc.ChainStreamInterceptor(s.Callers.Stream()),
	}
}

// DialOptions 返回出站连接该挂的身份。鉴权关闭时返回 nil。
func (s Settings) DialOptions() []grpc.DialOption {
	if !s.On() {
		return nil
	}
	return DialOptions(s.Self.Name, s.Self.Token)
}

// DialOptions 是客户端侧:给这个连接上的每个 RPC 带上身份。
//
// 挂在连接上而不是逐个 RPC 传:漏传一个就是一次无声的越权或失败,
// 而连接级挂载漏不掉。
func DialOptions(name, token string) []grpc.DialOption {
	attach := func(ctx context.Context) context.Context {
		return metadata.AppendToOutgoingContext(ctx, HeaderName, name, HeaderToken, token)
	}
	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any,
			cc *grpc.ClientConn, inv grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return inv(attach(ctx), method, req, reply, cc, opts...)
		}),
		grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
			method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(attach(ctx), desc, cc, method, opts...)
		}),
	}
}

// streamWithCtx 让流处理器看到带身份的 ctx。
type streamWithCtx struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *streamWithCtx) Context() context.Context { return s.ctx }
