package gateway

import (
	"context"
	"testing"

	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/gatewaytest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

type fakeHistory struct {
	resp *historyv1.ListResponse
	err  error
	last *historyv1.ListRequest
}

func (f *fakeHistory) List(_ context.Context, req *historyv1.ListRequest) (*historyv1.ListResponse, error) {
	f.last = req
	return f.resp, f.err
}

func historyResultOf(t *testing.T, payload []byte) *gatewayv1.HistoryResult {
	t.Helper()
	r := &gatewayv1.HistoryResult{}
	if err := proto.Unmarshal(payload, r); err != nil {
		t.Fatalf("decode HistoryResult: %v", err)
	}
	return r
}

func askHistory(t *testing.T, p *gatewaytest.Peer, req *gatewayv1.HistoryRequest) *gwx.Frame {
	t.Helper()
	if err := p.Send(&gwx.Frame{
		Cmd: CmdHistory, Seq: 9, Payload: mustEncode(t, req),
	}); err != nil {
		t.Fatalf("send history: %v", err)
	}
	return recv(t, p)
}

func TestHistoryReturnsPage(t *testing.T) {
	h := &fakeHistory{resp: &historyv1.ListResponse{
		Msgs: []*historyv1.Message{
			{Seq: 1, Sender: 100, Body: []byte("a"), Ts: 10},
			{Seq: 2, Sender: 101, Body: []byte("b"), Ts: 11, Kind: "conv_event"},
		},
		HasMore: true,
	}}
	cfg := testConfig()
	cfg.History = h
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios") // uid 7

	f := askHistory(t, p, &gatewayv1.HistoryRequest{Conv: "g:1", Limit: 2})
	if f.Cmd != CmdHistoryResult {
		t.Fatalf("cmd = %d, want CmdHistoryResult", f.Cmd)
	}
	if f.Seq != 9 {
		// 请求与应答靠帧头 Seq 关联:客户端会并发发多个查询。
		t.Fatalf("result seq = %d, want 9 (echo of the request)", f.Seq)
	}
	got := historyResultOf(t, f.Payload)
	if !got.GetHasMore() || len(got.GetMsgs()) != 2 {
		t.Fatalf("result = %+v, want 2 msgs and has_more", got)
	}
	if got.GetMsgs()[1].GetKind() != "conv_event" {
		t.Fatalf("kind = %q, want conv_event", got.GetMsgs()[1].GetKind())
	}

	// uid 必须来自连接,不是客户端自报 —— 历史是用户数据。
	if h.last.GetUid() != 7 {
		t.Fatalf("service got uid %d, want 7 from the connection", h.last.GetUid())
	}
	if h.last.GetConv() != "g:1" {
		t.Fatalf("service got conv %q", h.last.GetConv())
	}
}

func TestHistoryForbidden(t *testing.T) {
	cfg := testConfig()
	cfg.History = &fakeHistory{err: status.Error(codes.PermissionDenied, "not a member")}
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	f := askHistory(t, p, &gatewayv1.HistoryRequest{Conv: "g:1"})
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if code := errorOf(t, f).GetCode(); code != CodeForbidden {
		t.Fatalf("code = %v, want CodeForbidden", code)
	}
}

// TestHistoryFailureKeepsConnection 历史查询失败不该断连:它是读操作,
// 断连会把「翻不了历史」升级成「收不到消息」。
func TestHistoryFailureKeepsConnection(t *testing.T) {
	cfg := testConfig()
	cfg.History = &fakeHistory{err: status.Error(codes.Internal, "pg down")}
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	f := askHistory(t, p, &gatewayv1.HistoryRequest{Conv: "g:1"})
	if code := errorOf(t, f).GetCode(); code != CodeInternal {
		t.Fatalf("code = %v, want CodeInternal", code)
	}

	// 连接仍然可用:再发一帧 ping 能拿到 pong。
	if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 10}); err != nil {
		t.Fatalf("ping after failed history: %v", err)
	}
	if f := recv(t, p); f.Cmd != CmdPong {
		t.Fatalf("cmd = %d, want CmdPong", f.Cmd)
	}
}

func TestHistoryBadPayload(t *testing.T) {
	cfg := testConfig()
	cfg.History = &fakeHistory{resp: &historyv1.ListResponse{}}
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	if err := p.Send(&gwx.Frame{Cmd: CmdHistory, Seq: 3, Payload: []byte{0xff, 0xff}}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if code := errorOf(t, recv(t, p)).GetCode(); code != CodeBadRequest {
		t.Fatalf("code = %v, want CodeBadRequest", code)
	}

	if err := p.Send(&gwx.Frame{Cmd: CmdHistory, Seq: 4, Payload: mustEncode(t, &gatewayv1.HistoryRequest{})}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if code := errorOf(t, recv(t, p)).GetCode(); code != CodeBadRequest {
		t.Fatalf("empty conv code = %v, want CodeBadRequest", code)
	}
}

// TestHistoryWithoutService 没配 History 时给明确的错误,而不是静默什么都不回
// —— 客户端会一直等到超时,那和「服务挂了」分不开。
func TestHistoryWithoutService(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	f := askHistory(t, p, &gatewayv1.HistoryRequest{Conv: "g:1"})
	if code := errorOf(t, f).GetCode(); code != CodeInternal {
		t.Fatalf("code = %v, want CodeInternal", code)
	}
}

// TestHistoryRequiresAuth 未认证连接不能拉历史 —— 那时 uid 是 0,
// 服务端会当成「不是成员」,但那道防线不该依赖服务端。
func TestHistoryRequiresAuth(t *testing.T) {
	h := &fakeHistory{resp: &historyv1.ListResponse{}}
	cfg := testConfig()
	cfg.History = h
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")

	if err := p.Send(&gwx.Frame{Cmd: CmdHistory, Seq: 1, Payload: mustEncode(t, &gatewayv1.HistoryRequest{Conv: "g:1"})}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if code := errorOf(t, recv(t, p)).GetCode(); code != CodeUnauthed {
		t.Fatalf("code = %v, want CodeUnauthed", code)
	}
	if h.last != nil {
		t.Fatal("history service was called by an unauthenticated connection")
	}
}

// TestHistoryClipsOversizedPage 一页装不下时按帧预算截断,并置 has_more。
// 不截断的话整帧编码失败,客户端只能看到一个超时。
func TestHistoryClipsOversizedPage(t *testing.T) {
	body := make([]byte, 1024)
	msgs := make([]*historyv1.Message, 0, 20)
	for i := 0; i < 20; i++ {
		msgs = append(msgs, &historyv1.Message{Seq: int64(i + 1), Body: body})
	}
	cfg := testConfig()
	cfg.MaxPayload = 4096 // 一页只能装下约 3 条
	cfg.History = &fakeHistory{resp: &historyv1.ListResponse{Msgs: msgs}}
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	f := askHistory(t, p, &gatewayv1.HistoryRequest{Conv: "g:1", Limit: 20})
	if f.Cmd != CmdHistoryResult {
		t.Fatalf("cmd = %d, want CmdHistoryResult (payload %q)", f.Cmd, f.Payload)
	}
	got := historyResultOf(t, f.Payload)
	if n := len(got.GetMsgs()); n == 0 || n >= 20 {
		t.Fatalf("msgs = %d, want a truncated page", n)
	}
	if !got.GetHasMore() {
		t.Fatal("has_more = false, want true for a truncated page")
	}
	// BACKWARD 必须保留最新的那几条:客户端拿这一页里最小的 seq 继续往回翻,
	// 砍掉头部的话那些 seq 比客户端手里的最小值还小,再也不会被请求到。
	n := len(got.GetMsgs())
	if last := got.GetMsgs()[n-1].GetSeq(); last != 20 {
		t.Fatalf("last seq = %d, want 20 (BACKWARD keeps the latest)", last)
	}
}

// TestHistoryClipKeepsOldestForForward FORWARD 的截断方向相反:客户端往后翻,
// 砍掉更大的那几条,否则它们会被跳过。
func TestHistoryClipKeepsOldestForForward(t *testing.T) {
	body := make([]byte, 1024)
	msgs := make([]*historyv1.Message, 0, 20)
	for i := 0; i < 20; i++ {
		msgs = append(msgs, &historyv1.Message{Seq: int64(i + 1), Body: body})
	}
	cfg := testConfig()
	cfg.MaxPayload = 4096
	cfg.History = &fakeHistory{resp: &historyv1.ListResponse{Msgs: msgs}}
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "1.1.1.1:1")
	auth(t, p, "tk-1", "ios")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdHistory, Seq: 9, Payload: mustEncode(t, &gatewayv1.HistoryRequest{
			Conv: "g:1", Limit: 20,
			Direction: historyv1.Direction_DIRECTION_FORWARD,
		}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	got := historyResultOf(t, f.Payload)
	if len(got.GetMsgs()) == 0 || !got.GetHasMore() {
		t.Fatalf("result = %d msgs has_more=%v", len(got.GetMsgs()), got.GetHasMore())
	}
	if first := got.GetMsgs()[0].GetSeq(); first != 1 {
		t.Fatalf("first seq = %d, want 1 (FORWARD keeps the oldest)", first)
	}
}
