package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/deliver"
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

type fakeValidator struct {
	calls int
	err   error
}

func (f *fakeValidator) Validate(_ context.Context, _ Envelope, _ *msgv1.Content) error {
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

// textBody 把一段文本包成线格式的 Content。
//
// 正文从「纯字节」变成 Content 之后,这是每个测试的入口 —— 它必须和客户端
// 做的事完全一样:marshal,而不是传裸字符串。
func textBody(s string) []byte {
	b, err := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: s}},
	})
	if err != nil {
		panic(err)
	}
	return b
}

func req() *ingressv1.SendRequest {
	return &ingressv1.SendRequest{Uid: 1001, Device: "ios", Conv: "c1", Cmid: "m1", Body: textBody("hi")}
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

func TestValidatorFailureIsNotWritten(t *testing.T) {
	// 校验组件自身故障(比如查会话库超时):这条还没写 raw,确定未写。
	// 用 FailedPrecondition 而不是 Unavailable:前者让网关回可重试错误帧
	// 并**保持连接**(PG 抖一下不该把所有在途连接打断),后者会让网关断连。
	d := &fakeDeliverer{}
	v := &fakeValidator{err: context.DeadlineExceeded}
	s := newService(d, v)

	_, err := s.Send(context.Background(), req())
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("err = %v, want FailedPrecondition", err)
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

func TestInvalidIsNotWritten(t *testing.T) {
	// sequencer 判定畸形说明网关漏了校验,是系统 bug;但**确定未写**,
	// 所以用 InvalidArgument 让网关回错误帧并保持连接,而不是 Internal
	// 把整条连接打断。
	d := &fakeDeliverer{res: deliver.Result{Invalid: true}}
	_, err := newService(d, nil).Send(context.Background(), req())
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v, want InvalidArgument", err)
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

// ---- 解码 ----

// 不是合法 protobuf 的 body 属于客户端 bug(BAD_REQUEST),不是业务拒绝。
// 两者的提示对象不同:一个要用户升级客户端,一个要用户改内容。
func TestSendRejectsMalformedBody(t *testing.T) {
	s := newService(&fakeDeliverer{}, nil)
	r := req()
	// 0xff 的字段号是 31、wire type 是 7(非法),任何实现都会拒。
	r.Body = []byte{0xff, 0xff, 0xff}

	_, err := s.Send(context.Background(), r)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

// 空 body 解出来是合法的空 Content(proto3 语义),但 oneof 没设 —— 放过去
// 的话下游会存一条谁也渲染不了的消息。
func TestSendRejectsEmptyContent(t *testing.T) {
	s := newService(&fakeDeliverer{}, nil)
	r := req()
	r.Body = nil

	_, err := s.Send(context.Background(), r)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}
}

type recordingValidator struct {
	got *msgv1.Content
}

func (v *recordingValidator) Validate(_ context.Context, _ Envelope, c *msgv1.Content) error {
	v.got = c
	return nil
}

// 校验器拿到的是解好的 Content,不是原始字节 —— 否则每个校验器都要自己解,
// 而这条路径上的每条消息都要付这个成本。
func TestSendPassesDecodedContentToValidator(t *testing.T) {
	v := &recordingValidator{}
	s := newService(&fakeDeliverer{res: deliver.Result{Seq: 1}}, v)
	r := req()
	r.Body = textBody("你好世界")

	if _, err := s.Send(context.Background(), r); err != nil {
		t.Fatalf("send: %v", err)
	}
	if v.got == nil {
		t.Fatal("校验器没有拿到 content")
	}
	if got := v.got.GetText().GetText(); got != "你好世界" {
		t.Fatalf("content = %q, want 你好世界", got)
	}
}

// 传下去的必须是原始字节,不是重新编码的 content。
//
// 代价有两个:① 未知字段会丢 —— 旧版服务端遇到新版客户端的字段会静默吃掉;
// ② 字节变化会让「同一条消息」在链路上有两种表示,线上排查时对不上。
//
// 用地址比较而不是字节比较:重新 marshal 出来的字节很可能与原始字节完全相同
// (同一份定义、确定性编码),那样字节比较抓不到这个错误。
func TestSendDeliversOriginalBody(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := newService(d, nil)
	r := req()

	if _, err := s.Send(context.Background(), r); err != nil {
		t.Fatalf("send: %v", err)
	}
	if len(d.calls) != 1 {
		t.Fatalf("deliver 调用 %d 次", len(d.calls))
	}
	got := d.calls[0].Body
	if len(got) == 0 || &got[0] != &r.Body[0] {
		t.Fatal("投递的 body 是新分配的切片:说明解码之后又编码回去了")
	}
}
