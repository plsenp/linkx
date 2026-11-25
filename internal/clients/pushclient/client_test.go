package pushclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/plsenp/linkx/internal/seqmsg"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

type fakeSvc struct {
	gatewayv1.UnimplementedGatewayPushServiceServer

	mu   sync.Mutex
	reqs []*gatewayv1.PushRequest
}

func (f *fakeSvc) Push(_ context.Context, req *gatewayv1.PushRequest) (*gatewayv1.PushResponse, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	f.mu.Unlock()
	return &gatewayv1.PushResponse{Delivered: int32(len(req.GetUids()))}, nil
}

func (f *fakeSvc) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reqs)
}

func startSvc(t *testing.T) (*fakeSvc, grpc.DialOption) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	svc := &fakeSvc{}
	gs := grpc.NewServer()
	gatewayv1.RegisterGatewayPushServiceServer(gs, svc)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	return svc, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	})
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestPushMapsFieldsToWire(t *testing.T) {
	svc, dialer := startSvc(t)
	cli := New(testLogger(), dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(cli.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	m := seqmsg.Message{
		Conv: "g:1", Seq: 42, Sender: 1001, Kind: "conv_event",
		Body: []byte("body"), Ts: 1_700_000_000_123,
	}
	res, err := cli.Push(ctx, "gw1", m, []int64{7, 8})
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	if res.Delivered != 2 {
		t.Fatalf("delivered = %d, want 2", res.Delivered)
	}

	if svc.calls() != 1 {
		t.Fatalf("server got %d calls, want 1", svc.calls())
	}
	req := svc.reqs[0]
	if got := req.GetMsg(); got.GetConv() != "g:1" || got.GetSeq() != 42 ||
		got.GetSender() != "1001" || got.GetKind() != "conv_event" ||
		string(got.GetBody()) != "body" || got.GetTs() != 1_700_000_000_123 {
		// sender 走线上格式是十进制字符串,与 kafka header 里的形态一致。
		t.Fatalf("wire msg = %+v", got)
	}
	if len(req.GetUids()) != 2 {
		t.Fatalf("uids = %v, want two", req.GetUids())
	}
}

// TestPushReusesConnectionPerGateway 同地址复用连接。滚动发布之外网关地址
// 是稳定的,每条消息新建一条 HTTP/2 连接会让推送的固定开销压过传输本身。
func TestPushReusesConnectionPerGateway(t *testing.T) {
	svc, dialer := startSvc(t)
	cli := New(testLogger(), dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(cli.Close)

	ctx := context.Background()
	m := seqmsg.Message{Conv: "g:1", Seq: 1, Sender: 1}
	for i := 0; i < 3; i++ {
		if _, err := cli.Push(ctx, "gw1", m, []int64{7}); err != nil {
			t.Fatalf("push %d: %v", i, err)
		}
	}
	if svc.calls() != 3 {
		t.Fatalf("server got %d calls, want 3", svc.calls())
	}

	cli.mu.Lock()
	n := len(cli.conns)
	cli.mu.Unlock()
	if n != 1 {
		t.Fatalf("pooled %d conns for one gateway, want 1", n)
	}
}

// TestPushSeparatesGateways 不同地址不共用连接(否则会把 A 网关的消息发给 B)。
func TestPushSeparatesGateways(t *testing.T) {
	svc, dialer := startSvc(t)
	cli := New(testLogger(), dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	t.Cleanup(cli.Close)

	ctx := context.Background()
	m := seqmsg.Message{Conv: "g:1", Seq: 1, Sender: 1}
	for _, gw := range []string{"gw1", "gw2", "gw1"} {
		if _, err := cli.Push(ctx, gw, m, []int64{7}); err != nil {
			t.Fatalf("push %s: %v", gw, err)
		}
	}
	if svc.calls() != 3 {
		t.Fatalf("server got %d calls, want 3", svc.calls())
	}
	cli.mu.Lock()
	n := len(cli.conns)
	cli.mu.Unlock()
	if n != 2 {
		t.Fatalf("pooled %d conns, want 2", n)
	}
}

// shouldDropConn 的分类是"故障放大"与"不放大"的分界,逐档钉住。
func TestShouldDropConn(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"网关不可达", status.Error(codes.Unavailable, "connection refused"), true},
		{"连接被对端关闭", status.Error(codes.Unavailable, "transport is closing"), true},
		{"单次超时", status.Error(codes.DeadlineExceeded, "push timeout"), false},
		{"调用方取消", status.Error(codes.Canceled, "context canceled"), false},
		{"限流", status.Error(codes.ResourceExhausted, "too many requests"), false},
		{"业务错误", status.Error(codes.InvalidArgument, "payload too large"), false},
		{"普通错误", errors.New("boom"), false},
	}
	for _, c := range cases {
		if got := shouldDropConn(c.err); got != c.want {
			t.Errorf("%s: shouldDropConn = %v, want %v", c.name, got, c.want)
		}
	}
}

// pushErrCli 是可控失败的 GatewayPushServiceClient。
type pushErrCli struct{ err error }

func (c pushErrCli) Push(context.Context, *gatewayv1.PushRequest, ...grpc.CallOption) (*gatewayv1.PushResponse, error) {
	return nil, c.err
}

// 超时/取消不能丢弃共享连接:pusher 的消息消费与回执回调并发用同一个
// Client,一次慢调用若关掉连接,同网关其他在途推送会陪葬。
func TestPushKeepsConnOnTimeout(t *testing.T) {
	cli := New(testLogger())
	t.Cleanup(cli.Close)

	conn, err := grpc.NewClient("passthrough:///127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	cli.conns["gw1"] = &entry{conn: conn, cli: pushErrCli{err: status.Error(codes.DeadlineExceeded, "push timeout")}}

	if _, err := cli.Push(context.Background(), "gw1", seqmsg.Message{Conv: "g:1", Seq: 1}, []int64{7}); err == nil {
		t.Fatal("Push 应返回错误")
	}
	if cli.conns["gw1"] == nil {
		t.Fatal("DeadlineExceeded 不该丢弃池化连接")
	}
}

// 连接级失败必须丢弃:否则 gRPC 的重连退避会把一次网关故障放大成长达
// 数分钟的投递失败窗口(HANDOVER §10 记录的实测事故)。
func TestPushDropsConnOnUnavailable(t *testing.T) {
	cli := New(testLogger())
	t.Cleanup(cli.Close)

	conn, err := grpc.NewClient("passthrough:///127.0.0.1:1", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	cli.conns["gw1"] = &entry{conn: conn, cli: pushErrCli{err: status.Error(codes.Unavailable, "connection refused")}}

	if _, err := cli.Push(context.Background(), "gw1", seqmsg.Message{Conv: "g:1", Seq: 1}, []int64{7}); err == nil {
		t.Fatal("Push 应返回错误")
	}
	if cli.conns["gw1"] != nil {
		t.Fatal("Unavailable 必须丢弃池化连接,否则下次推送仍撞在重连退避窗口里")
	}
}
