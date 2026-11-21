package ingressclient

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/ingress"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

type fakeDeliverer struct {
	calls []deliver.Outbound
	res   deliver.Result
	err   error
}

func (f *fakeDeliverer) Send(_ context.Context, m deliver.Outbound) (deliver.Result, error) {
	f.calls = append(f.calls, m)
	return f.res, f.err
}

// start 起一个真的 gRPC server(bufconn,不占端口),返回连到它的 client。
// 这样验证的是 oneof 的编解码与错误映射,而不只是 client 的本地逻辑。
func start(t *testing.T, d *fakeDeliverer, v ingress.Validator) *Client {
	t.Helper()
	return startWith(t, ingress.ServiceConfig{Deliverer: d, Validator: v})
}

// startWith 允许用例定制整个 ServiceConfig(撤回策略、超时……)。
func startWith(t *testing.T, cfg ingress.ServiceConfig) *Client {
	t.Helper()
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	ingressv1.RegisterIngressServiceServer(gs, ingress.NewService(cfg))
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return NewFromConn(conn)
}

func outbound() deliver.Outbound {
	return deliver.Outbound{Conv: "c1", Sender: "1001", Device: "android", Cmid: "m1", Body: textBody("hi")}
}

func TestSendOK(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 42, Dup: true}}
	c := start(t, d, nil)
	res, err := c.Send(context.Background(), outbound())
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if res.Seq != 42 || !res.Dup || res.Busi != nil {
		t.Fatalf("result = %+v, want seq 42 dup", res)
	}
	if len(d.calls) != 1 || d.calls[0].Device != "android" {
		t.Fatalf("calls = %+v, want device android", d.calls)
	}
}

// rejectingValidator 让服务端返回业务拒绝,验证 oneof 的往返。
type rejectingValidator struct{ code ingressv1.BusiCode }

func (r rejectingValidator) Validate(context.Context, ingress.Envelope, *msgv1.Content) error {
	return &ingress.BusiRejection{Code: r.code, Msg: "rejected"}
}

func TestBusiErrorRoundTrip(t *testing.T) {
	c := start(t, &fakeDeliverer{}, rejectingValidator{
		code: ingressv1.BusiCode_BUSI_CODE_MUTED,
	})
	res, err := c.Send(context.Background(), outbound())
	if err != nil {
		t.Fatalf("business rejection must not surface as an error: %v", err)
	}
	if res.Busi == nil {
		t.Fatal("expected Busi, got nil")
	}
	// client 已经把 BusiCode 翻成网关协议的错误码。
	if res.Busi.Code != int32(gatewayv1.ErrorCode_ERROR_CODE_MUTED) {
		t.Fatalf("code = %v, want MUTED", gatewayv1.ErrorCode(res.Busi.Code))
	}
}

func TestBusiToGatewayCode(t *testing.T) {
	cases := []struct {
		in   ingressv1.BusiCode
		want gatewayv1.ErrorCode
	}{
		{ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP, gatewayv1.ErrorCode_ERROR_CODE_NOT_IN_GROUP},
		{ingressv1.BusiCode_BUSI_CODE_MUTED, gatewayv1.ErrorCode_ERROR_CODE_MUTED},
		{ingressv1.BusiCode_BUSI_CODE_BLOCKED, gatewayv1.ErrorCode_ERROR_CODE_BLOCKED},
		{ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND, gatewayv1.ErrorCode_ERROR_CODE_CONV_NOT_FOUND},
		{ingressv1.BusiCode_BUSI_CODE_UNSPECIFIED, gatewayv1.ErrorCode_ERROR_CODE_BAD_REQUEST},
	}
	for _, c := range cases {
		if got := busiToGatewayCode(c.in); got != c.want {
			t.Fatalf("busiToGatewayCode(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

// 撤回的往返:uid 来自 Outbound.Sender(网关填的),target_seq 原样透传,
// 正文由服务端构造 —— client 只负责把三个返回分支翻成 Result。
func TestRevokeRoundTrip(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 21, Dup: true}}
	c := startWith(t, ingress.ServiceConfig{
		Deliverer:    d,
		RevokePolicy: allowRevoke{},
	})

	res, err := c.Revoke(context.Background(), deliver.Revoke{
		Conv: "c1", Sender: "1001", Device: "ios", Cmid: "r1", TargetSeq: 19,
	})
	if err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if res.Seq != 21 || !res.Dup || res.Busi != nil {
		t.Fatalf("result = %+v", res)
	}
	if len(d.calls) != 1 || d.calls[0].Kind != deliver.KindRevoke || d.calls[0].Cmid != "r1" {
		t.Fatalf("calls = %+v", d.calls)
	}
}

func TestRevokeBusinessErrorRoundTrip(t *testing.T) {
	c := startWith(t, ingress.ServiceConfig{
		Deliverer:    &fakeDeliverer{},
		RevokePolicy: denyRevoke{code: ingressv1.BusiCode_BUSI_CODE_REVOKE_EXPIRED},
	})
	res, err := c.Revoke(context.Background(), deliver.Revoke{
		Conv: "c1", Sender: "1001", Cmid: "r1", TargetSeq: 19,
	})
	if err != nil {
		t.Fatalf("业务拒绝不得报成 error: %v", err)
	}
	if res.Busi == nil {
		t.Fatal("want Busi, got nil")
	}
	if res.Busi.Code != int32(gatewayv1.ErrorCode_ERROR_CODE_REVOKE_EXPIRED) {
		t.Fatalf("code = %v, want REVOKE_EXPIRED", gatewayv1.ErrorCode(res.Busi.Code))
	}
}

type allowRevoke struct{}

func (allowRevoke) Check(_ context.Context, req *ingressv1.RevokeRequest) (ingress.RevokeTarget, error) {
	return ingress.RevokeTarget{Seq: req.GetTargetSeq(), Sender: req.GetUid()}, nil
}

type denyRevoke struct{ code ingressv1.BusiCode }

func (d denyRevoke) Check(context.Context, *ingressv1.RevokeRequest) (ingress.RevokeTarget, error) {
	return ingress.RevokeTarget{}, &ingress.BusiRejection{Code: d.code, Msg: "rejected"}
}

func TestDeliverFailureIsError(t *testing.T) {
	c := start(t, &fakeDeliverer{err: context.DeadlineExceeded}, nil)
	// 服务端把投递失败包成 Unavailable;client 原样返回 error,
	// gateway 会据此回 timeout 并关连接,客户端重发是安全的。
	if _, err := c.Send(context.Background(), outbound()); err == nil {
		t.Fatal("deliver failure must surface as an error, not a BusiError")
	}
}

func TestInvalidSender(t *testing.T) {
	c := start(t, &fakeDeliverer{}, nil)
	m := outbound()
	m.Sender = "not-a-number"
	if _, err := c.Send(context.Background(), m); err == nil {
		t.Fatal("non-numeric sender must be rejected before the RPC")
	}
}

// textBody 把文本包成线格式的 Content —— ingress 现在会解 body,
// 传裸字节会被判为 BAD_REQUEST。
func textBody(s string) []byte {
	b, err := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: s}},
	})
	if err != nil {
		panic(err)
	}
	return b
}

// 每个 BusiCode 都必须有网关侧的映射。
//
// 漏一个的后果不是报错,是静默落到 BAD_REQUEST —— 而 BAD_REQUEST 的语义是
// 「报文畸形,升级客户端」。用户明明只是发得太长,却收到「你的客户端有问题」。
//
// 遍历生成代码的枚举名表,新增码漏映射时这条会红。
func TestEveryBusiCodeHasMapping(t *testing.T) {
	for v, name := range ingressv1.BusiCode_name {
		code := ingressv1.BusiCode(v)
		if code == ingressv1.BusiCode_BUSI_CODE_UNSPECIFIED {
			continue // 0 不会出现在真实响应里
		}
		got := busiToGatewayCode(code)
		if got == gatewayv1.ErrorCode_ERROR_CODE_BAD_REQUEST {
			t.Errorf("%s 没有映射,落到了 BAD_REQUEST 兜底", name)
		}
	}
}

// SendAsService 的往返:as_uid 必须原样到达服务端(它决定 sender),
// 正文一个字节都不能变(通话服务按新版协议编的字段不能被吃掉)。
func TestSendAsServiceRoundTrip(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 7}}
	c := startAuthed(t, d, nil, callCaller(), "call", "tk-call")

	body := callBody()
	res, err := c.SendAsService(context.Background(), deliver.ServiceSend{
		AsUID: 1001, Device: "call-svc", Conv: "p:1001:2002", Cmid: "call-abc", Body: body,
	})
	if err != nil {
		t.Fatalf("send as service: %v", err)
	}
	if res.Seq != 7 || res.Busi != nil {
		t.Fatalf("result = %+v", res)
	}
	if len(d.calls) != 1 {
		t.Fatalf("deliverer called %d times", len(d.calls))
	}
	if got := d.calls[0]; got.Sender != "1001" || got.Cmid != "call-abc" || string(got.Body) != string(body) {
		t.Fatalf("outbound = %+v", got)
	}
}

// 业务拒绝同样走 oneof,不能被当成传输错误 —— 调用方要能区分
// 「这条不该发」和「服务调不通,该退避重试」。
func TestSendAsServiceBusiError(t *testing.T) {
	c := startAuthed(t, &fakeDeliverer{}, rejectingValidator{
		code: ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP,
	}, callCaller(), "call", "tk-call")
	res, err := c.SendAsService(context.Background(), deliver.ServiceSend{
		AsUID: 1001, Conv: "g:42", Cmid: "s1", Body: callBody(),
	})
	if err != nil {
		t.Fatalf("business rejection must not surface as an error: %v", err)
	}
	if res.Busi == nil || res.Busi.Code != int32(gatewayv1.ErrorCode_ERROR_CODE_NOT_IN_GROUP) {
		t.Fatalf("result = %+v, want NOT_IN_GROUP", res)
	}
}

// callCaller 是通话服务那一侧的配置:as_uid 任意,但只能写 call。
func callCaller() caller.Config {
	return caller.Config{
		"call": {Token: "tk-call", Content: []string{"call"},
			Allow: []string{ingressv1.IngressService_SendAsService_FullMethodName}},
	}
}

func callBody() []byte {
	b, err := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Call{Call: &msgv1.Call{
			Media:  msgv1.CallMedia_CALL_MEDIA_VIDEO,
			Result: msgv1.CallResult_CALL_RESULT_MISSED,
			CallId: "call-abc",
		}},
	})
	if err != nil {
		panic(err)
	}
	return b
}

// startAuthed 起一个装了调用方鉴权的 server,并用给定的身份连它。
//
// 与 start 分开而不是给它加参数:不带鉴权的 start 是绝大多数用例的基准,
// 而这里验证的是另一条链路 —— 令牌 → 身份 → 能力判定,任何一环断了都该红。
func startAuthed(t *testing.T, d *fakeDeliverer, v ingress.Validator,
	cfg caller.Config, name, token string) *Client {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(cfg.Unary()))
	ingressv1.RegisterIngressServiceServer(gs, ingress.NewService(ingress.ServiceConfig{
		Deliverer: d,
		Validator: v,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}))
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	opts := append([]grpc.DialOption{
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(name, token)...)
	conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
	if err != nil {
		t.Fatalf("dial bufconn: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return NewFromConn(conn)
}

// 完整链路:令牌换成身份,身份带上 uid 与 content,服务端按它判定。
func TestSendAsServiceWithCallerToken(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 11}}
	c := startAuthed(t, d, nil, callCaller(), "call", "tk-call")

	res, err := c.SendAsService(context.Background(), deliver.ServiceSend{
		AsUID: 1001, Conv: "p:1001:2002", Cmid: "call-abc", Body: callBody(),
	})
	if err != nil {
		t.Fatalf("send as service: %v", err)
	}
	if res.Seq != 11 || res.Busi != nil {
		t.Fatalf("result = %+v", res)
	}
}

// 令牌对了但白名单没给这个 RPC:PermissionDenied。这条守的是「网关的令牌
// 也调不动 SendAsService」—— 它的 allow 里没有这个方法。
func TestSendAsServiceMethodNotAllowed(t *testing.T) {
	cfg := caller.Config{
		"gateway": {Token: "tk-gw", Allow: []string{ingressv1.IngressService_Send_FullMethodName}},
	}
	c := startAuthed(t, &fakeDeliverer{}, nil, cfg, "gateway", "tk-gw")

	_, err := c.SendAsService(context.Background(), deliver.ServiceSend{
		AsUID: 1001, Conv: "g:42", Cmid: "s1", Body: callBody(),
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
}
