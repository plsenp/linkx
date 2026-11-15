package messageclient

import (
	"context"
	"io"
	"log/slog"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/plsenp/linkx/deliver"
	"github.com/plsenp/linkx/message"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	messagev1 "github.com/plsenp/linkx/proto/linkx/message/v1"
)

type fakeDeliverer struct {
	res deliver.Result
	err error
}

func (f *fakeDeliverer) Send(_ context.Context, _ deliver.Outbound) (deliver.Result, error) {
	return f.res, f.err
}

// start 起一个真的 gRPC server(bufconn,不占端口),返回连到它的 client。
// 这样就验证了 oneof 的编解码与错误映射,而不只是 client 的本地逻辑。
func start(t *testing.T, d *fakeDeliverer) *Client {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	messagev1.RegisterMessageServiceServer(gs, message.NewServer(message.Config{
		Deliverer: d,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	}))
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
	return deliver.Outbound{Conv: "c1", Sender: "1001", Cmid: "m1", Body: []byte("hi")}
}

func TestSendOK(t *testing.T) {
	c := start(t, &fakeDeliverer{res: deliver.Result{Seq: 42, Dup: true}})
	res, err := c.Send(context.Background(), outbound())
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	if res.Seq != 42 || !res.Dup || res.Busi != nil {
		t.Fatalf("result = %+v, want seq 42 dup", res)
	}
}

func TestBusiToGatewayCode(t *testing.T) {
	cases := []struct {
		in   messagev1.BusiCode
		want gatewayv1.ErrorCode
	}{
		{messagev1.BusiCode_BUSI_CODE_NOT_IN_GROUP, gatewayv1.ErrorCode_ERROR_CODE_NOT_IN_GROUP},
		{messagev1.BusiCode_BUSI_CODE_MUTED, gatewayv1.ErrorCode_ERROR_CODE_MUTED},
		{messagev1.BusiCode_BUSI_CODE_BLOCKED, gatewayv1.ErrorCode_ERROR_CODE_BLOCKED},
		{messagev1.BusiCode_BUSI_CODE_CONV_NOT_FOUND, gatewayv1.ErrorCode_ERROR_CODE_CONV_NOT_FOUND},
		{messagev1.BusiCode_BUSI_CODE_UNSPECIFIED, gatewayv1.ErrorCode_ERROR_CODE_BAD_REQUEST},
	}
	for _, c := range cases {
		if got := busiToGatewayCode(c.in); got != c.want {
			t.Fatalf("busiToGatewayCode(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestDeliverFailureIsError(t *testing.T) {
	c := start(t, &fakeDeliverer{err: context.DeadlineExceeded})
	// 服务端把投递失败包成 Unavailable;client 原样返回 error,
	// gateway 会据此回 timeout 并关连接,客户端重发是安全的。
	if _, err := c.Send(context.Background(), outbound()); err == nil {
		t.Fatal("deliver failure must surface as an error, not a BusiError")
	}
}

func TestInvalidSender(t *testing.T) {
	c := start(t, &fakeDeliverer{})
	m := outbound()
	m.Sender = "not-a-number"
	if _, err := c.Send(context.Background(), m); err == nil {
		t.Fatal("non-numeric sender must be rejected before the RPC")
	}
}
