package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/deliver"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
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

type fakeValidator struct {
	calls int
	err   error
}

func (f *fakeValidator) Validate(_ context.Context, _ *ingressv1.SendRequest) error {
	f.calls++
	return f.err
}

func newService(d *fakeDeliverer, v Validator) *Service {
	return NewService(ServiceConfig{
		Deliverer: d,
		Validator: v,
		Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func req() *ingressv1.SendRequest {
	return &ingressv1.SendRequest{Uid: 1001, Device: "ios", Conv: "c1", Cmid: "m1", Body: []byte("hi")}
}

func TestSendOK(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 7, Dup: true}}
	s := newService(d, nil)

	resp, err := s.Send(context.Background(), req())
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	ok, isOK := resp.GetResult().(*ingressv1.SendResponse_Ok)
	if !isOK {
		t.Fatalf("result = %T, want Ok", resp.GetResult())
	}
	if ok.Ok.GetSeq() != 7 || !ok.Ok.GetDup() {
		t.Fatalf("ack = %+v, want seq 7 dup true", ok.Ok)
	}
	if len(d.calls) != 1 {
		t.Fatalf("deliverer called %d times", len(d.calls))
	}
	// uid 必须转成十进制字符串交给 ingress,和 raw header 的约定一致;device 原样传递。
	if got := d.calls[0]; got.Sender != "1001" || got.Device != "ios" || got.Conv != "c1" || got.Cmid != "m1" {
		t.Fatalf("outbound = %+v", got)
	}
}

func TestValidatorRejectsBeforeDelivering(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	v := &fakeValidator{err: &BusiRejection{
		Code: ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP,
		Msg:  "not a member",
	}}
	s := newService(d, v)

	resp, err := s.Send(context.Background(), req())
	if err != nil {
		// 业务拒绝必须是正常返回,不能是 gRPC error。
		t.Fatalf("busi rejection must not be a gRPC error: %v", err)
	}
	be, isErr := resp.GetResult().(*ingressv1.SendResponse_Error)
	if !isErr {
		t.Fatalf("result = %T, want Error", resp.GetResult())
	}
	if be.Error.GetCode() != ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP {
		t.Fatalf("code = %v", be.Error.GetCode())
	}
	// 关键:被拒绝的消息不能走到投递,否则会分配 seq 再丢弃,留下空洞。
	if len(d.calls) != 0 {
		t.Fatalf("deliverer called %d times after rejection", len(d.calls))
	}
}

func TestValidatorFailureIsRetryable(t *testing.T) {
	// 校验组件自身故障(比如查会话库超时):这条还没写 raw,重试安全。
	d := &fakeDeliverer{}
	v := &fakeValidator{err: context.DeadlineExceeded}
	s := newService(d, v)

	_, err := s.Send(context.Background(), req())
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("err = %v, want Unavailable", err)
	}
	if len(d.calls) != 0 {
		t.Fatal("must not deliver when validation failed")
	}
}

func TestSendRejectsMissingFields(t *testing.T) {
	cases := []struct {
		name string
		req  *ingressv1.SendRequest
	}{
		{"no uid", &ingressv1.SendRequest{Conv: "c", Cmid: "m"}},
		{"no conv", &ingressv1.SendRequest{Uid: 1, Cmid: "m"}},
		{"no cmid", &ingressv1.SendRequest{Uid: 1, Conv: "c"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			d := &fakeDeliverer{}
			_, err := newService(d, nil).Send(context.Background(), c.req)
			if status.Code(err) != codes.InvalidArgument {
				t.Fatalf("err = %v, want InvalidArgument", err)
			}
			if len(d.calls) != 0 {
				t.Fatal("must not reach the deliverer")
			}
		})
	}
}

func TestDeliverFailureIsRetryable(t *testing.T) {
	d := &fakeDeliverer{err: context.DeadlineExceeded}
	_, err := newService(d, nil).Send(context.Background(), req())
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("err = %v, want Unavailable", err)
	}
}

func TestInvalidIsInternal(t *testing.T) {
	// sequencer 判定畸形说明网关漏了校验,是系统 bug,不是客户端问题。
	d := &fakeDeliverer{res: deliver.Result{Invalid: true}}
	_, err := newService(d, nil).Send(context.Background(), req())
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want Internal", err)
	}
}

func TestBusiRejectionError(t *testing.T) {
	e := &BusiRejection{Code: ingressv1.BusiCode_BUSI_CODE_MUTED}
	if e.Error() == "" {
		t.Fatal("empty message must fall back to the code name")
	}
	var rej *BusiRejection
	if !errors.As(error(e), &rej) {
		t.Fatal("BusiRejection must be discoverable via errors.As")
	}
}
