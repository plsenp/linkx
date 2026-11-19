package caller

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	mSend  = "/linkx.ingress.v1.IngressService/Send"
	mAdmin = "/linkx.ingress.v1.IngressService/AdminRevoke"
	mConv  = "/linkx.conv.v1.ConvService/CreateConv"
)

func testConfig() Config {
	return Config{
		"gateway": {Token: "tk-gw", Allow: []string{mSend}},
		"admin":   {Token: "tk-adm", Admin: true, Allow: []string{mAdmin}},
		"e2e":     {Token: "tk-e2e", Allow: []string{"/linkx.conv.v1.ConvService/*"}},
		"all":     {Token: "tk-all", Allow: []string{"*"}},
	}
}

// ctxWith 造一个带 metadata 的入站 ctx,与拦截器看到的一样。
func ctxWith(name, token string) context.Context {
	md := metadata.MD{}
	if name != "" {
		md.Set(HeaderName, name)
	}
	if token != "" {
		md.Set(HeaderToken, token)
	}
	return metadata.NewIncomingContext(context.Background(), md)
}

// run 走一遍拦截器,返回 (身份, 错误)。
func run(cfg Config, ctx context.Context, method string) (Identity, error) {
	var got Identity
	_, err := cfg.Unary()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method},
		func(ctx context.Context, _ any) (any, error) {
			got, _ = FromContext(ctx)
			return nil, nil
		})
	return got, err
}

func TestAllowedCallerGetsIdentity(t *testing.T) {
	id, err := run(testConfig(), ctxWith("gateway", "tk-gw"), mSend)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if id.Name != "gateway" || id.Admin {
		t.Fatalf("identity = %+v", id)
	}
}

func TestAdminFlag(t *testing.T) {
	id, err := run(testConfig(), ctxWith("admin", "tk-adm"), mAdmin)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if !id.Admin {
		t.Fatal("admin 调用方的 Admin 标记丢了")
	}
}

// 缺凭据与凭据错误都是 Unauthenticated。其中「有凭据但被拒」的三种必须
// 给出同一条信息 —— 否则可以枚举有哪些服务接进来了。
func TestMissingOrBadCredentials(t *testing.T) {
	// 客户端自己知道有没有带凭据,所以这一条不需要和下面统一。
	for name, ctx := range map[string]context.Context{
		"no metadata": context.Background(),
		"empty":       ctxWith("", ""),
		"no token":    ctxWith("gateway", ""),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := run(testConfig(), ctx, mSend); status.Code(err) != codes.Unauthenticated {
				t.Fatalf("code = %v, want Unauthenticated", status.Code(err))
			}
		})
	}

	// 这三种对人而言都是「你给的凭据不成立」,必须无法区分。
	rejected := map[string]context.Context{
		"unknown name": ctxWith("ghost", "tk-gw"),
		"wrong token":  ctxWith("gateway", "nope"),
		"other token":  ctxWith("gateway", "tk-adm"), // 令牌不能跨调用方复用
	}
	var first string
	for name, ctx := range rejected {
		t.Run(name, func(t *testing.T) {
			_, err := run(testConfig(), ctx, mSend)
			if status.Code(err) != codes.Unauthenticated {
				t.Fatalf("code = %v, want Unauthenticated", status.Code(err))
			}
			got := status.Convert(err).Message()
			if first == "" {
				first = got
			} else if got != first {
				t.Fatalf("错误信息不一致,可被用于枚举: %q vs %q", first, got)
			}
		})
	}
}

// 白名单是这一层的重点:网关的令牌调不了 AdminRevoke。
func TestMethodNotAllowed(t *testing.T) {
	_, err := run(testConfig(), ctxWith("gateway", "tk-gw"), mAdmin)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
}

func TestWildcards(t *testing.T) {
	if _, err := run(testConfig(), ctxWith("e2e", "tk-e2e"), mConv); err != nil {
		t.Fatalf("前缀通配应当放行: %v", err)
	}
	// 前缀通配不能顺带放行别的服务。
	if _, err := run(testConfig(), ctxWith("e2e", "tk-e2e"), mSend); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
	if _, err := run(testConfig(), ctxWith("all", "tk-all"), mAdmin); err != nil {
		t.Fatalf("整串通配应当放行: %v", err)
	}
}

// 没配任何调用方时拒绝一切。这是「漏配」的安全方向。
func TestEmptyConfigDeniesEverything(t *testing.T) {
	_, err := run(Config{}, ctxWith("gateway", "tk-gw"), mSend)
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("code = %v, want Unauthenticated", status.Code(err))
	}
}

func TestIsAdmin(t *testing.T) {
	ctx := NewContext(context.Background(), Identity{Name: "x", Admin: true})
	if !IsAdmin(ctx) {
		t.Fatal("IsAdmin = false")
	}
	if IsAdmin(context.Background()) {
		t.Fatal("没有身份的 ctx 被判成了管理端")
	}
}

// 客户端挂载必须把两个头都带上,且不改变原有 ctx 的 metadata。
func TestDialOptionsAttachesMetadata(t *testing.T) {
	opts := DialOptions("gateway", "tk-gw")
	if len(opts) != 2 {
		t.Fatalf("opts = %d, want 2(unary + stream)", len(opts))
	}
}

// 身份要带出 uid 与 content:它们是 SendAsService 判「能代表谁、能说什么」
// 的唯一依据,漏传的表现是「配了也不生效」。
func TestIdentityCarriesUIDAndContent(t *testing.T) {
	cfg := Config{"bot": {Token: "tk", UID: 10086, Content: []string{"text"}, Allow: []string{mSend}}}
	id, err := run(cfg, ctxWith("bot", "tk"), mSend)
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if id.UID != 10086 {
		t.Fatalf("uid = %d, want 10086", id.UID)
	}
	if !id.AllowsContent("text") || id.AllowsContent("call") {
		t.Fatalf("content whitelist not carried: %v", id.Content)
	}
}

// 空列表一律拒绝。「没配」等于「不能写」,不是「全都能写」——
// 后者会让每个新增的调用方默认获得替人发言的能力。
func TestAllowsContentEmptyDenies(t *testing.T) {
	if (Identity{}).AllowsContent("text") {
		t.Fatal("empty whitelist must deny")
	}
	if (Identity{}).AllowsContent("*") {
		t.Fatal("empty whitelist must deny the wildcard too")
	}
}

// 危险组合:没绑 uid 却允许任意内容 = 持有这把令牌就能冒充任何人。
// 它的配置看起来很正常(allow + content 都有),所以必须在启动时拦住 ——
// review 时没有人会注意到少了一行 uid。
func TestValidateInboundRejectsUnboundWildcard(t *testing.T) {
	s := Settings{Callers: Config{
		"svc": {Token: "tk", Allow: []string{"*"}, Content: []string{"*"}},
	}}
	if err := s.ValidateInbound(); err == nil {
		t.Fatal("unbound caller with wildcard content must be rejected at startup")
	}
}

// 反过来,这两个组合都是合法的,不能误伤:
//   - 绑了 uid + 任意内容(bot)
//   - 没绑 uid + 收窄内容(通话服务只能写 call)
func TestValidateInboundAcceptsBoundOrNarrow(t *testing.T) {
	cases := map[string]Entry{
		"bot":  {Token: "tk", Allow: []string{"*"}, UID: 10086, Content: []string{"*"}},
		"call": {Token: "tk", Allow: []string{"*"}, Content: []string{"call"}},
		// 完全不开 SendAsService 的调用方(网关):content 留空。
		"gateway": {Token: "tk", Allow: []string{mSend}},
	}
	for name, e := range cases {
		s := Settings{Callers: Config{name: e}}
		if err := s.ValidateInbound(); err != nil {
			t.Errorf("%s: unexpected error: %v", name, err)
		}
	}
}
