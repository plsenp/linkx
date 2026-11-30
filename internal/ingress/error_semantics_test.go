package ingress

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/deliver"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

// TestDeliverErrorSemantics 固化 gRPC 层的错误分类:网关据此决定「保持连接」
// 还是「断连」。
//
//   - 确定未写(NotWritten,如 NATS 断连的 fail-fast)→ FailedPrecondition;
//   - 可能已写(produce 成功但等 seq 超时)→ Unavailable;
//   - sequencer 判畸形(确定未写)→ InvalidArgument。
func TestDeliverErrorSemantics(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"not written", deliver.NotWritten(errors.New("nats disconnected")), codes.FailedPrecondition},
		{"maybe written", errors.New("reply timeout"), codes.Unavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := &fakeDeliverer{err: tc.err}
			s := newService(d, nil)
			_, err := s.Send(context.Background(), req())
			if got := status.Code(err); got != tc.want {
				t.Fatalf("code = %v, want %v (err %v)", got, tc.want, err)
			}
		})
	}

	t.Run("invalid", func(t *testing.T) {
		d := &fakeDeliverer{res: deliver.Result{Invalid: true}}
		s := newService(d, nil)
		_, err := s.Send(context.Background(), req())
		if got := status.Code(err); got != codes.InvalidArgument {
			t.Fatalf("code = %v, want InvalidArgument", got)
		}
	})
}

// TestValidateFailureIsNotWritten 验证校验组件故障被归为「确定未写」:
// 校验发生在写 raw 之前,PG 抖一下不该把所有在途连接打断。
func TestValidateFailureIsNotWritten(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	v := &fakeValidator{err: errors.New("pg down")}
	s := newService(d, v)

	_, err := s.Send(context.Background(), req())
	if got := status.Code(err); got != codes.FailedPrecondition {
		t.Fatalf("code = %v, want FailedPrecondition", got)
	}
	if len(d.calls) != 0 {
		t.Fatal("validator failure must not reach the deliverer")
	}
}

// TestDeliverRejectsOversizeBody 验证正文上限:超过网关帧预算的正文能写进
// raw 但永远推不出去,必须在写之前拒绝(gRPC 默认能收 4MB,不拦就是黑洞)。
func TestDeliverRejectsOversizeBody(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := NewService(ServiceConfig{Deliverer: d, MaxBodyBytes: 64})

	big := &ingressv1.SendRequest{
		Uid: 1001, Device: "ios", Conv: "c1", Cmid: "m1",
		Body: textBody(strings.Repeat("x", 200)), // protobuf 后 > 64 字节
	}
	_, err := s.Send(context.Background(), big)
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument", got)
	}
	if len(d.calls) != 0 {
		t.Fatal("oversize body must not reach the deliverer")
	}

	// 上限内正常放行。
	if _, err := s.Send(context.Background(), req()); err != nil {
		t.Fatalf("small body rejected: %v", err)
	}
}

// TestSendFailsFastWhenNATSDown 验证 NATS 断连时 Send 在 produce 之前快速
// 失败,且错误被标记为「确定未写」—— 不能让每条消息都等满 ReplyTimeout。
func TestSendFailsFastWhenNATSDown(t *testing.T) {
	i := &Ingress{natsDown: &atomic.Bool{}}
	i.natsDown.Store(true)

	_, err := i.Send(context.Background(), deliver.Outbound{Conv: "c", Cmid: "m", Body: []byte("x")})
	if !errors.Is(err, ErrNATSDisconnected) {
		t.Fatalf("err = %v, want ErrNATSDisconnected", err)
	}
	if !deliver.IsNotWritten(err) {
		t.Fatal("nats-down failure happens before produce, it must be classified as not-written")
	}
}

// TestStatsReportsNATSState 验证监控能区分 NATS 断连与正常。
func TestStatsReportsNATSState(t *testing.T) {
	i := &Ingress{natsDown: &atomic.Bool{}}
	if n, up := i.Stats(); n != 0 || !up {
		t.Fatalf("stats = (%d,%v), want (0,true)", n, up)
	}
	i.natsDown.Store(true)
	if _, up := i.Stats(); up {
		t.Fatal("stats must report nats down")
	}
	i.seqTimeouts.Store(3)
	if n, _ := i.Stats(); n != 3 {
		t.Fatalf("seqTimeouts = %d, want 3", n)
	}
}
