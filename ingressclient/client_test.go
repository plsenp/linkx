package ingressclient

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/deliver"
	"github.com/plsenp/linkx/ingress"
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

func (r rejectingValidator) Validate(context.Context, *ingressv1.SendRequest, *msgv1.Content) error {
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
