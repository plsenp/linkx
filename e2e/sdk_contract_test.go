package main

// Go Server SDK 与服务端鉴权层的契约测试。
//
// 这里不测业务逻辑(那是 e2e 主套件的活),只钉住两件事:
//
//  1. SDK 发出的 caller 元数据必须被 internal/caller 拦截器接受;
//  2. 业务拒绝(oneof BusiError)与传输错误在 SDK 侧被分成两类,
//     前者不可重试。
//
// 之所以放在 e2e 包:只有 root module 同时能 import internal/caller
// 与 sdk/server(sdk 模块不允许 import 服务端 internal)。

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
	sdkserver "github.com/plsenp/linkx/sdk/server"
)

type fakeIngress struct {
	ingressv1.UnimplementedIngressServiceServer

	name      string
	uid       int64
	contentOK bool
}

func (f *fakeIngress) SendAsService(ctx context.Context, req *ingressv1.SendAsServiceRequest) (*ingressv1.SendAsServiceResponse, error) {
	id, ok := caller.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "no caller identity")
	}
	f.name, f.uid, f.contentOK = id.Name, id.UID, id.AllowsContent("text")
	if req.GetCmid() == "reject" {
		return &ingressv1.SendAsServiceResponse{Result: &ingressv1.SendAsServiceResponse_Error{
			Error: &ingressv1.BusiError{Code: ingressv1.BusiCode_BUSI_CODE_MUTED, Msg: "被禁言"},
		}}, nil
	}
	return &ingressv1.SendAsServiceResponse{Result: &ingressv1.SendAsServiceResponse_Ok{
		Ok: &ingressv1.SendAck{Seq: 9},
	}}, nil
}

func newFakeIngress(t *testing.T) (*bufconn.Listener, *fakeIngress) {
	t.Helper()
	cfg := caller.Config{
		"oa": caller.Entry{
			Token:   "tok",
			Allow:   []string{"/linkx.ingress.v1.IngressService/SendAsService"},
			UID:     42,
			Content: []string{"text"},
		},
	}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(cfg.Unary()))
	fake := &fakeIngress{}
	ingressv1.RegisterIngressServiceServer(gs, fake)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis, fake
}

func dialSDK(t *testing.T, lis *bufconn.Listener, cal sdkserver.Caller) (*sdkserver.Client, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return sdkserver.Dial(ctx, sdkserver.Options{
		Addr:   "passthrough:///bufnet",
		Caller: cal,
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	})
}

func textContentBytes(t *testing.T) []byte {
	t.Helper()
	b, err := proto.Marshal(&msgv1.Content{Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: "hello"}}})
	if err != nil {
		t.Fatalf("marshal content: %v", err)
	}
	return b
}

// 元数据键名必须与服务端完全一致;两边任何一侧改名都应在这里先红。
func TestServerSDKHeaderNamesMatchCaller(t *testing.T) {
	if sdkserver.HeaderCaller != caller.HeaderName || sdkserver.HeaderToken != caller.HeaderToken {
		t.Fatalf("SDK headers (%q,%q) != caller (%q,%q)",
			sdkserver.HeaderCaller, sdkserver.HeaderToken, caller.HeaderName, caller.HeaderToken)
	}
}

func TestServerSDKCallerAcceptedByInterceptor(t *testing.T) {
	lis, fake := newFakeIngress(t)
	c, err := dialSDK(t, lis, sdkserver.Caller{Name: "oa", Token: "tok"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	ack, err := c.SendAsService(context.Background(), &ingressv1.SendAsServiceRequest{
		AsUid: 42, Device: "oa-bot", Conv: "c1", Cmid: "cm-1", Body: textContentBytes(t),
	})
	if err != nil {
		t.Fatalf("SendAsService: %v", err)
	}
	if ack.GetSeq() != 9 {
		t.Fatalf("seq = %d, want 9", ack.GetSeq())
	}
	if fake.name != "oa" || fake.uid != 42 || !fake.contentOK {
		t.Fatalf("server saw identity name=%q uid=%d contentOK=%v", fake.name, fake.uid, fake.contentOK)
	}
}

func TestServerSDKBusinessErrorNotRetryable(t *testing.T) {
	lis, _ := newFakeIngress(t)
	c, err := dialSDK(t, lis, sdkserver.Caller{Name: "oa", Token: "tok"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()

	_, err = c.SendAsService(context.Background(), &ingressv1.SendAsServiceRequest{
		AsUid: 42, Conv: "c1", Cmid: "reject", Body: textContentBytes(t),
	})
	be, ok := sdkserver.AsBusinessError(err)
	if !ok {
		t.Fatalf("want BusinessError, got %v", err)
	}
	if be.Code != ingressv1.BusiCode_BUSI_CODE_MUTED {
		t.Fatalf("code = %v", be.Code)
	}
	if sdkserver.Retryable(err) {
		t.Fatal("business rejection must not be retryable")
	}
}

func TestServerSDKRequiresCaller(t *testing.T) {
	lis, _ := newFakeIngress(t)
	if _, err := dialSDK(t, lis, sdkserver.Caller{}); err == nil {
		t.Fatal("empty caller must fail at Dial (server is default-deny)")
	}
}

// 令牌不对时服务端回 Unauthenticated;SDK 必须把它归为不可重试。
func TestServerSDKWrongTokenNotRetryable(t *testing.T) {
	lis, _ := newFakeIngress(t)
	if _, err := dialSDK(t, lis, sdkserver.Caller{Name: "oa", Token: "wrong"}); err == nil {
		// bufconn 的 Dial 是懒连接,这里期望首个 RPC 才失败。
	}
	c, err := dialSDK(t, lis, sdkserver.Caller{Name: "oa", Token: "wrong"})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	_, err = c.SendAsService(context.Background(), &ingressv1.SendAsServiceRequest{
		AsUid: 42, Conv: "c1", Cmid: "cm-2", Body: textContentBytes(t),
	})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong token => %v, want Unauthenticated", err)
	}
	if sdkserver.Retryable(err) {
		t.Fatal("Unauthenticated must not be retryable")
	}
}
