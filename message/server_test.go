package message

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/deliver"
	messagev1 "github.com/plsenp/linkx/proto/linkx/message/v1"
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

func newServer(d *fakeDeliverer) *Server {
	return NewServer(Config{
		Deliverer: d,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestSendOK(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 7, Dup: true}}
	s := newServer(d)

	resp, err := s.Send(context.Background(), &messagev1.SendRequest{
		Uid: 1001, Conv: "c1", Cmid: "m1", Body: []byte("hi"),
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	ok, isOK := resp.GetResult().(*messagev1.SendResponse_Ok)
	if !isOK {
		t.Fatalf("result = %T, want Ok", resp.GetResult())
	}
	if ok.Ok.GetSeq() != 7 || !ok.Ok.GetDup() {
		t.Fatalf("ack = %+v, want seq 7 dup true", ok.Ok)
	}

	if len(d.calls) != 1 {
		t.Fatalf("deliverer called %d times", len(d.calls))
	}
	got := d.calls[0]
	// uid 必须转成十进制字符串交给 ingress,和 raw header 的约定一致。
	if got.Sender != "1001" || got.Conv != "c1" || got.Cmid != "m1" || string(got.Body) != "hi" {
		t.Fatalf("outbound = %+v", got)
	}
}

func TestSendRejectsMissingFields(t *testing.T) {
	cases := []struct {
		name string
		req  *messagev1.SendRequest
	}{
		{"no uid", &messagev1.SendRequest{Conv: "c", Cmid: "m"}},
		{"no conv", &messagev1.SendRequest{Uid: 1, Cmid: "m"}},
		{"no cmid", &messagev1.SendRequest{Uid: 1, Conv: "c"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := &fakeDeliverer{}
			_, err := newServer(d).Send(context.Background(), c.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("err = %v, want InvalidArgument", err)
			}
			if len(d.calls) != 0 {
				t.Fatal("must not reach the deliverer")
			}
		})
	}
}

func TestSendFailureIsRetryable(t *testing.T) {
	// 无法确定是否已分配 seq:必须表达成可重试,不能是业务拒绝。
	d := &fakeDeliverer{err: context.DeadlineExceeded}
	_, err := newServer(d).Send(context.Background(), &messagev1.SendRequest{
		Uid: 1, Conv: "c", Cmid: "m",
	})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("err = %v, want Unavailable", err)
	}
}

func TestSendInvalidIsInternal(t *testing.T) {
	// sequencer 判定畸形说明网关漏了校验,是系统 bug,不是客户端问题。
	d := &fakeDeliverer{res: deliver.Result{Invalid: true}}
	_, err := newServer(d).Send(context.Background(), &messagev1.SendRequest{
		Uid: 1, Conv: "c", Cmid: "m",
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want Internal", err)
	}
}
