package gateway

import (
	"context"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// TestPushOverRealGRPC 走真实的 gRPC 栈(只是把传输换成内存管道)。
//
// 只测单元函数的话,proto 定义、服务注册、生成的 client stub 三者对不上都不会
// 被发现 —— 而它们分属三份自动生成的代码,恰恰是最容易各改各的地方。
func TestPushOverRealGRPC(t *testing.T) {
	svc, tr := startPush(t, 0)
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios") // uid 7

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	gatewayv1.RegisterGatewayPushServiceServer(gs, svc)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	cli := gatewayv1.NewGatewayPushServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := cli.Push(ctx, &gatewayv1.PushRequest{
		Msg: &gatewayv1.Push{
			Conv: "c-grpc", Seq: 9, Body: []byte("payload"), Sender: "7",
			Ts: 1700000000123, Kind: "conv_event",
		},
		Uids: []int64{7},
	})
	if err != nil {
		t.Fatalf("Push rpc: %v", err)
	}
	if resp.GetDelivered() != 1 || resp.GetFailed() != 0 || resp.GetOffline() != 0 {
		t.Fatalf("resp = %+v, want delivered=1 failed=0 offline=0", resp)
	}

	f := recv(t, p)
	if f.Cmd != CmdPush {
		t.Fatalf("cmd = %d, want CmdPush", f.Cmd)
	}
	got := pushOf(t, f)
	if got.GetConv() != "c-grpc" || got.GetSeq() != 9 || string(got.GetBody()) != "payload" ||
		got.GetKind() != "conv_event" || got.GetTs() != 1700000000123 {
		t.Fatalf("push payload = %+v, fields did not survive the round trip", got)
	}
}
