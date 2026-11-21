package historyclient

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/plsenp/linkx/internal/history"
	"github.com/plsenp/linkx/internal/seqmsg"

	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

// 这一组测试跑的是真实的 history.Service(只把存储换成内存),因为
// 「客户端怎么发」和「服务端怎么理解」之间的错位是这一层最可能出问题的地方:
// 两边各自单测都绿,拼起来方向反了、uid 没带上,都能通过。

type memLoader struct {
	msgs []seqmsg.Message // 按 seq 升序
}

func (m *memLoader) LoadRange(_ context.Context, _ string, before int64, limit int32) ([]seqmsg.Message, error) {
	out := make([]seqmsg.Message, 0, limit)
	for i := len(m.msgs) - 1; i >= 0 && int32(len(out)) < limit; i-- {
		if m.msgs[i].Seq < before {
			out = append(out, m.msgs[i])
		}
	}
	return out, nil
}

func (m *memLoader) LoadAfter(_ context.Context, _ string, after int64, limit int32) ([]seqmsg.Message, error) {
	out := make([]seqmsg.Message, 0, limit)
	for _, msg := range m.msgs {
		if msg.Seq > after {
			out = append(out, msg)
			if int32(len(out)) >= limit {
				break
			}
		}
	}
	return out, nil
}

type allowAll struct{}

func (allowAll) CanAccess(context.Context, string, int64) (bool, error) { return true, nil }

type denyAll struct{}

func (denyAll) CanAccess(context.Context, string, int64) (bool, error) { return false, nil }

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func start(t *testing.T, l history.Loader, a history.Access) grpc.DialOption {
	t.Helper()
	svc, err := history.New(history.Config{Loader: l, Access: a, Logger: testLogger()})
	if err != nil {
		t.Fatalf("history.New: %v", err)
	}

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer()
	historyv1.RegisterHistoryServiceServer(gs, svc)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	return grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	})
}

func TestListRoundTrip(t *testing.T) {
	msgs := make([]seqmsg.Message, 5)
	for i := range msgs {
		msgs[i] = seqmsg.Message{
			Conv: "g:1", Seq: int64(i + 1), Sender: int64(100 + i),
			Body: []byte("m"), Ts: int64(1000 + i),
		}
	}
	dialer := start(t, &memLoader{msgs: msgs}, allowAll{})

	cli, err := Dial("passthrough:///bufnet",
		dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := cli.List(ctx, &historyv1.ListRequest{
		Uid: 100, Conv: "g:1", Limit: 2,
		Direction: historyv1.Direction_DIRECTION_BACKWARD,
	})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	got := resp.GetMsgs()
	if len(got) != 2 || got[0].GetSeq() != 4 || got[1].GetSeq() != 5 {
		t.Fatalf("seqs = %v, want the latest two [4 5]", got)
	}
	if !resp.GetHasMore() {
		t.Fatal("has_more = false, want true")
	}
}

func TestListForward(t *testing.T) {
	msgs := make([]seqmsg.Message, 5)
	for i := range msgs {
		msgs[i] = seqmsg.Message{Conv: "g:1", Seq: int64(i + 1), Sender: 1, Body: []byte("m")}
	}
	dialer := start(t, &memLoader{msgs: msgs}, allowAll{})

	cli, err := Dial("passthrough:///bufnet",
		dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	resp, err := cli.List(context.Background(), &historyv1.ListRequest{
		Uid: 1, Conv: "g:1", Seq: 2, Direction: historyv1.Direction_DIRECTION_FORWARD,
	})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	got := resp.GetMsgs()
	if len(got) != 3 || got[0].GetSeq() != 3 || got[2].GetSeq() != 5 {
		t.Fatalf("seqs = %v, want [3 4 5]", got)
	}
}

// TestListPermissionDeniedIsNotAnRPCFailure 拒绝必须是可识别的 status code,
// 而不是被包成 "unknown error":网关靠 code 决定回哪个错误帧。
func TestListPermissionDenied(t *testing.T) {
	dialer := start(t, &memLoader{}, denyAll{})
	cli, err := Dial("passthrough:///bufnet",
		dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	_, err = cli.List(context.Background(), &historyv1.ListRequest{Uid: 1, Conv: "g:1"})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("err = %v, want PermissionDenied", err)
	}
}

func TestListEmpty(t *testing.T) {
	dialer := start(t, &memLoader{}, allowAll{})
	cli, err := Dial("passthrough:///bufnet",
		dialer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })

	resp, err := cli.List(context.Background(), &historyv1.ListRequest{Uid: 1, Conv: "g:1"})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(resp.GetMsgs()) != 0 || resp.GetHasMore() {
		t.Fatalf("resp = %+v, want empty", resp)
	}
}

// TestDialBadAddress 地址不可达时 NewClient 不报错(gRPC 是懒连接),
// 错在第一次调用出现 —— 这个测试固定这个预期,免得有人把它当同步拨号用。
func TestDialBadAddress(t *testing.T) {
	cli, err := Dial("127.0.0.1:1")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer func() { _ = cli.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err = cli.List(ctx, &historyv1.ListRequest{Uid: 1, Conv: "g:1"})
	if err == nil {
		t.Fatal("want an error from an unreachable address")
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want a dial/timeout failure", err)
	}
}
