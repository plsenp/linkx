package ingress

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/deliver"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// asCtx 构造一个已认证的调用方。参数就是 caller.Entry 里会配的东西。
func asCtx(name string, uid int64, content ...string) context.Context {
	return caller.NewContext(context.Background(), caller.Identity{
		Name: name, UID: uid, Content: content,
	})
}

func asReq(asUID int64, body []byte) *ingressv1.SendAsServiceRequest {
	return &ingressv1.SendAsServiceRequest{
		AsUid: asUID, Device: "bot-1", Conv: "g:42", Cmid: "s1", Body: body,
	}
}

func callBody() []byte {
	b, err := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Call{Call: &msgv1.Call{
			Media:      msgv1.CallMedia_CALL_MEDIA_AUDIO,
			Result:     msgv1.CallResult_CALL_RESULT_COMPLETED,
			DurationMs: 61000,
			CallId:     "call-abc",
		}},
	})
	if err != nil {
		panic(err)
	}
	return b
}

// 没有调用方身份 = 这个部署没开鉴权,或者调用方绕过了拦截器。
// 两种都不该能替别人写消息 —— 这与 AdminRevoke 的处理一致:
// 「关掉鉴权」和「保留服务端写消息的能力」不该同时成立。
func TestSendAsServiceRequiresCallerIdentity(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := newService(d, nil)

	_, err := s.SendAsService(context.Background(), asReq(1001, textBody("hi")))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
	if len(d.calls) != 0 {
		t.Fatalf("deliverer must not be called, got %d calls", len(d.calls))
	}
}

// bot 配了 uid=10086,就只能以 10086 发言。
// 这是「bot 不引入 is_bot 字段」的前提:它靠绑定身份而不是靠一个标记来约束。
func TestSendAsServiceBoundUIDMismatch(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := newService(d, nil)

	ctx := asCtx("bot", 10086, KindAny)
	_, err := s.SendAsService(ctx, asReq(1001, textBody("hi")))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
	if len(d.calls) != 0 {
		t.Fatalf("deliverer must not be called")
	}
}

// 通话服务的 as_uid 任意,但只能写 call。
// 写 text 被拒 —— 否则「能写通话记录」就等于「能以任何人身份发任何消息」。
func TestSendAsServiceContentWhitelist(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := newService(d, nil)

	ctx := asCtx("call", 0, KindCall)
	_, err := s.SendAsService(ctx, asReq(1001, textBody("hi")))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
	if len(d.calls) != 0 {
		t.Fatalf("deliverer must not be called")
	}
}

// 白名单为空 = 不能调这个 RPC。网关、pusher 的令牌不配 content 就自动没有
// 这个能力,不需要谁记得去关掉。
func TestSendAsServiceEmptyWhitelistDenies(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := newService(d, nil)

	ctx := asCtx("gateway", 0)
	_, err := s.SendAsService(ctx, asReq(1001, textBody("hi")))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
}

// 正常路径:通话记录。as_uid 是发起人,sender 必须落在 outbound 上 ——
// 它决定了推送给谁、历史里显示谁发起的。
func TestSendAsServiceCallRecord(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 42}}
	s := newService(d, nil)

	ctx := asCtx("call", 0, KindCall)
	resp, err := s.SendAsService(ctx, asReq(1001, callBody()))
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	ok, isOK := resp.GetResult().(*ingressv1.SendAsServiceResponse_Ok)
	if !isOK {
		t.Fatalf("result = %T, want Ok", resp.GetResult())
	}
	if ok.Ok.GetSeq() != 42 {
		t.Fatalf("seq = %d, want 42", ok.Ok.GetSeq())
	}
	if len(d.calls) != 1 {
		t.Fatalf("deliverer called %d times", len(d.calls))
	}
	// 正文原样传下去:重新 marshal 会丢未知字段,而这里的 body 是通话服务
	// 按新版协议编的,旧版 ingress 不该吃掉它不认识的字段。
	if got := d.calls[0]; got.Sender != "1001" || got.Device != "bot-1" ||
		got.Conv != "g:42" || got.Cmid != "s1" || string(got.Body) != string(callBody()) {
		t.Fatalf("outbound = %+v", got)
	}
}

// bot 走的是同一条 Validator:被禁言就发不出去。
// 为 bot 开特例会让「bot 能不能发」变成一套只有它自己走的判断 ——
// 而它明明只是 conv_member 里的一行记录。
func TestSendAsServiceGoesThroughValidator(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	v := &fakeValidator{err: &BusiRejection{
		Code: ingressv1.BusiCode_BUSI_CODE_MUTED,
		Msg:  "muted until 123",
	}}
	s := newService(d, v)

	ctx := asCtx("bot", 10086, KindAny)
	resp, err := s.SendAsService(ctx, asReq(10086, textBody("hi")))
	if err != nil {
		t.Fatalf("business rejection must not be a gRPC error: %v", err)
	}
	e, isErr := resp.GetResult().(*ingressv1.SendAsServiceResponse_Error)
	if !isErr {
		t.Fatalf("result = %T, want Error", resp.GetResult())
	}
	if e.Error.GetCode() != ingressv1.BusiCode_BUSI_CODE_MUTED {
		t.Fatalf("code = %v, want MUTED", e.Error.GetCode())
	}
	if len(d.calls) != 0 {
		t.Fatalf("deliverer must not be called on rejection")
	}
	if v.calls != 1 {
		t.Fatalf("validator called %d times, want 1", v.calls)
	}
}

// 空 body 解出来是合法的空 Content(proto3 语义),但没有任何内容类型。
// 放过去下游会存一条谁也渲染不了的消息。
func TestSendAsServiceRejectsEmptyContent(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := newService(d, nil)

	ctx := asCtx("bot", 10086, KindAny)
	if _, err := s.SendAsService(ctx, asReq(10086, nil)); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty body: code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := s.SendAsService(ctx, asReq(10086, []byte{0xff, 0xff})); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("garbage body: code = %v, want InvalidArgument", status.Code(err))
	}
	if len(d.calls) != 0 {
		t.Fatalf("deliverer must not be called")
	}
}

// as_uid 必须显式给。允许 0 表示「用配置里的」会让人分不清「忘了填」
// 和「故意的」,而这两种情况要给的错误完全不同。
func TestSendAsServiceRequiresAsUID(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 1}}
	s := newService(d, nil)

	ctx := asCtx("bot", 10086, KindAny)
	if _, err := s.SendAsService(ctx, asReq(0, textBody("hi"))); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument", status.Code(err))
	}
}

// ContentKind 必须与配置里用的名字一一对应。漏一个分支的表现是
// 「那个类型永远发不出去」,而 fail-closed 太安静,没人会注意到。
func TestContentKindCoversEveryBranch(t *testing.T) {
	cases := map[string]*msgv1.Content{
		KindText:     {Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: "x"}}},
		KindImage:    {Body: &msgv1.Content_Image{Image: &msgv1.Image{Url: "u"}}},
		KindFile:     {Body: &msgv1.Content_File{File: &msgv1.File{Url: "u"}}},
		KindAudio:    {Body: &msgv1.Content_Audio{Audio: &msgv1.Audio{Url: "u"}}},
		KindVideo:    {Body: &msgv1.Content_Video{Video: &msgv1.Video{Url: "u"}}},
		KindLocation: {Body: &msgv1.Content_Location{Location: &msgv1.Location{Lat: 1}}},
		KindCard:     {Body: &msgv1.Content_Card{Card: &msgv1.Card{Title: "t"}}},
		KindCall:     {Body: &msgv1.Content_Call{Call: &msgv1.Call{CallId: "c"}}},
		KindCustom:   {Body: &msgv1.Content_Custom{Custom: &msgv1.Custom{Type: "vote"}}},
	}
	for want, c := range cases {
		if got := ContentKind(c); got != want {
			t.Errorf("ContentKind = %q, want %q", got, want)
		}
	}
	// 空 Content 返回空串 —— 它不等于任何配置项,即拒绝。
	if got := ContentKind(&msgv1.Content{}); got != "" {
		t.Errorf("empty content kind = %q, want \"\"", got)
	}
}
