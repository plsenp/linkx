package gateway

import (
	"context"
	"testing"
	"time"

	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/gatewaytest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// startPush 用内存引擎起一套接入层,返回挂在它 Registry 上的下行服务。
//
// 走真实引擎而不是 mock Registry:Home 的关键行为(顶号、多端并存、关闭后
// 摘除)都是引擎负责的,假一个 Registry 等于把被测的语义换成自己的假设。
func startPush(t *testing.T, maxPayload int) (*PushService, *gatewaytest.Transport) {
	t.Helper()
	cfg := testConfig()
	cfg.Sender = &fakeSender{}
	h := NewHandler(context.Background(), HandlerConfig{
		Auth:        cfg.Auth,
		Sender:      cfg.Sender,
		SendTimeout: time.Second,
		Logger:      testLogger(),
	})
	srv, tr := gatewaytest.Start(t, serverOptions(h, cfg)...)
	return NewPushService(srv.Registry(), maxPayload, testLogger()), tr
}

func push(t *testing.T, svc *PushService, req *gatewayv1.PushRequest) *gatewayv1.PushResponse {
	t.Helper()
	resp, err := svc.Push(context.Background(), req)
	if err != nil {
		t.Fatalf("push: %v", err)
	}
	return resp
}

func pushOf(t *testing.T, f *gwx.Frame) *gatewayv1.Push {
	t.Helper()
	p := &gatewayv1.Push{}
	if err := proto.Unmarshal(f.Payload, p); err != nil {
		t.Fatalf("decode Push (cmd %d) from %q: %v", f.Cmd, f.Payload, err)
	}
	return p
}

func TestPushDeliversToAuthedConnection(t *testing.T) {
	svc, tr := startPush(t, 0)
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios") // tk-1 → uid 7

	resp := push(t, svc, &gatewayv1.PushRequest{
		Msg: &gatewayv1.Push{
			Conv: "c1", Seq: 42, Body: []byte("hello"), Sender: "7",
			Ts: 1700000000000, Kind: "conv_event",
		},
		Uids: []int64{7},
	})
	if resp.GetDelivered() != 1 || resp.GetFailed() != 0 || resp.GetOffline() != 0 {
		t.Fatalf("resp = %+v, want delivered=1 failed=0 offline=0", resp)
	}

	f := recv(t, p)
	if f.Cmd != CmdPush {
		t.Fatalf("cmd = %d, want CmdPush", f.Cmd)
	}
	if f.Seq != 0 {
		// 推送是服务端主动发起的,没有可关联的请求序号。填了反而会让客户端
		// 以为这是对它某个请求的应答。
		t.Fatalf("push frame seq = %d, want 0", f.Seq)
	}
	got := pushOf(t, f)
	if got.GetConv() != "c1" || got.GetSeq() != 42 || string(got.GetBody()) != "hello" ||
		got.GetSender() != "7" || got.GetTs() != 1700000000000 {
		t.Fatalf("push payload = %+v, want conv=c1 seq=42 body=hello sender=7 ts=1700000000000", got)
	}
	// kind 必须原样过一遍:客户端靠它判断 body 是用户内容还是 ConvEvent。
	if got.GetKind() != "conv_event" {
		t.Fatalf("kind = %q, want conv_event", got.GetKind())
	}
}

func TestPushFansOutToEveryDevice(t *testing.T) {
	svc, tr := startPush(t, 0)
	ios := connect(t, tr, "1.1.1.1:1")
	web := connect(t, tr, "1.1.1.1:2")
	auth(t, ios, "tk-1", "ios")
	auth(t, web, "tk-1", "web") // 同 uid 不同 device:两会话并存

	resp := push(t, svc, &gatewayv1.PushRequest{
		Msg:  &gatewayv1.Push{Conv: "c1", Seq: 1},
		Uids: []int64{7},
	})
	// delivered 是连接数不是 uid 数:一个 uid 两端在线就计两次。
	if resp.GetDelivered() != 2 {
		t.Fatalf("delivered = %d, want 2 (one per device)", resp.GetDelivered())
	}
	for _, p := range []*gatewaytest.Peer{ios, web} {
		if f := recv(t, p); f.Cmd != CmdPush || pushOf(t, f).GetSeq() != 1 {
			t.Fatalf("device did not receive the push: cmd=%d", f.Cmd)
		}
	}
}

func TestPushDeviceFilter(t *testing.T) {
	svc, tr := startPush(t, 0)
	ios := connect(t, tr, "1.1.1.1:1")
	web := connect(t, tr, "1.1.1.1:2")
	auth(t, ios, "tk-1", "ios")
	auth(t, web, "tk-1", "web")

	resp := push(t, svc, &gatewayv1.PushRequest{
		Msg:    &gatewayv1.Push{Conv: "c1", Seq: 1},
		Uids:   []int64{7},
		Device: "ios",
	})
	if resp.GetDelivered() != 1 {
		t.Fatalf("delivered = %d, want 1 (only the ios session)", resp.GetDelivered())
	}
	if f := recv(t, ios); f.Cmd != CmdPush {
		t.Fatalf("ios got cmd %d, want CmdPush", f.Cmd)
	}
	// web 上不该有任何东西。给足时间再确认空:直接 Recv 会因为等待超时而失败,
	// 那正是期望的结果,但断言要能区分「超时」和「收到了别的帧」。
	if f, err := web.Recv(50 * time.Millisecond); err == nil {
		t.Fatalf("web received cmd %d, want nothing", f.Cmd)
	}
}

func TestPushCountsOfflineUIDs(t *testing.T) {
	svc, tr := startPush(t, 0)
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios") // uid 7 在线

	resp := push(t, svc, &gatewayv1.PushRequest{
		Msg: &gatewayv1.Push{Conv: "c1", Seq: 1},
		// 7 在线,8 认证过但从没连上来,999 是无关 uid。
		Uids: []int64{7, 999, 0, -1},
	})
	if resp.GetDelivered() != 1 {
		t.Fatalf("delivered = %d, want 1", resp.GetDelivered())
	}
	// 0 和负数不是「离线用户」,是上游算错了,不计入 offline。
	if resp.GetOffline() != 1 {
		t.Fatalf("offline = %d, want 1 (only uid 999)", resp.GetOffline())
	}
}

func TestPushDedupesUIDs(t *testing.T) {
	svc, tr := startPush(t, 0)
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	resp := push(t, svc, &gatewayv1.PushRequest{
		Msg:  &gatewayv1.Push{Conv: "c1", Seq: 1},
		Uids: []int64{7, 7, 7},
	})
	if resp.GetDelivered() != 1 {
		t.Fatalf("delivered = %d, want 1 (duplicate uids must not fan out twice)", resp.GetDelivered())
	}
	if f := recv(t, p); f.Cmd != CmdPush {
		t.Fatalf("cmd = %d, want CmdPush", f.Cmd)
	}
	if f, err := p.Recv(50 * time.Millisecond); err == nil {
		t.Fatalf("got a second push (seq=%d), want none", f.Seq)
	}
}

func TestPushAfterCloseIsOffline(t *testing.T) {
	svc, tr := startPush(t, 0)
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	// WaitClosed 保证引擎的收口(含 Registry 摘除)已经跑完;不等的话这里
	// 测到的是竞态,不是行为。
	p.Close()
	p.WaitClosed(t, time.Second)

	resp := push(t, svc, &gatewayv1.PushRequest{
		Msg:  &gatewayv1.Push{Conv: "c1", Seq: 1},
		Uids: []int64{7},
	})
	if resp.GetDelivered() != 0 || resp.GetOffline() != 1 {
		t.Fatalf("resp = %+v, want delivered=0 offline=1", resp)
	}
}

func TestPushRejectsOversizedPayload(t *testing.T) {
	svc, tr := startPush(t, 16) // 比默认值小,便于构造
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	_, err := svc.Push(context.Background(), &gatewayv1.PushRequest{
		Msg:  &gatewayv1.Push{Conv: "c1", Body: make([]byte, 64)},
		Uids: []int64{7},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v, want InvalidArgument", err)
	}
}

func TestPushEmptyRequestIsNotAnError(t *testing.T) {
	svc, _ := startPush(t, 0)

	// 空 uid 集合是上游分组时算出来的正常结果,不该变成错误码。
	resp := push(t, svc, &gatewayv1.PushRequest{Msg: &gatewayv1.Push{Conv: "c1"}})
	if resp.GetDelivered() != 0 || resp.GetOffline() != 0 {
		t.Fatalf("resp = %+v, want all zero", resp)
	}

	// nil msg 是调用方 bug,必须报出来 —— 否则会静默推出一堆空帧。
	if _, err := svc.Push(context.Background(), &gatewayv1.PushRequest{Uids: []int64{7}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("nil msg err = %v, want InvalidArgument", err)
	}
}

// TestPushCountsSlowConsumerAsFailed 验证慢消费者只影响计数,不变成 RPC 错误。
//
// 期望值是「只要有一帧推不进去就算 failed」,不写死缓冲大小 —— 那是引擎的
// 内部数字,改了不该让这个测试跟着改。
func TestPushCountsSlowConsumerAsFailed(t *testing.T) {
	svc, tr := startPush(t, 0)
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	req := &gatewayv1.PushRequest{Msg: &gatewayv1.Push{Conv: "c1", Seq: 1}, Uids: []int64{7}}
	for i := 0; i < 10_000; i++ {
		resp := push(t, svc, req)
		if resp.GetFailed() > 0 {
			if resp.GetDelivered() != 0 {
				t.Fatalf("resp = %+v, want delivered=0 failed=1", resp)
			}
			return
		}
	}
	t.Fatal("never saw a failed write: the outbound buffer never filled up")
}
