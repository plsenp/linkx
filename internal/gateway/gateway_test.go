package gateway

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/gatewaytest"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// ---------- fakes ----------

type fakeSender struct {
	mu    sync.Mutex
	calls []Outbound
	res   Result
	err   error
}

func (f *fakeSender) Send(_ context.Context, m Outbound) (Result, error) {
	f.mu.Lock()
	f.calls = append(f.calls, m)
	res, err := f.res, f.err
	f.mu.Unlock()
	if err != nil {
		return Result{}, err
	}
	return res, nil
}

func (f *fakeSender) last() (Outbound, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		return Outbound{}, false
	}
	return f.calls[len(f.calls)-1], true
}

func (f *fakeSender) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

// ---------- helpers ----------

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func testConfig() Config {
	return Config{
		Auth:           StaticTokens{"tk-1": 7, "tk-2": 8},
		AuthTimeout:    time.Minute, // 测试里不希望 reaper 插手
		MaxUnauth:      0,
		MaxUnauthPerIP: 0,
	}
}

// start 用 gwx 的内存引擎驱动 Handler,走的是与线上相同的公开契约
// (OnOpen / OnFrame 串行 / OnClose 恰好一次),不监听 socket。
func start(t *testing.T, cfg Config, sender Sender) (*Handler, *gatewaytest.Transport) {
	t.Helper()
	cfg.Sender = sender
	if cfg.Logger == nil {
		cfg.Logger = testLogger()
	}
	if cfg.Auth == nil {
		cfg.Auth = testConfig().Auth
	}
	h := NewHandler(context.Background(), HandlerConfig{
		Auth:            cfg.Auth,
		Sender:          cfg.Sender,
		Revoker:         cfg.Revoker,
		Presence:        cfg.Presence,
		History:         cfg.History,
		Exports:         cfg.Exports,
		Reads:           cfg.Reads,
		Convs:           cfg.Convs,
		SendTimeout:     time.Second,
		HistoryTimeout:  time.Second,
		MaxPayload:      cfg.MaxPayload,
		MaxAuthed:       cfg.MaxAuthed,
		MaxAuthedPerUID: cfg.MaxAuthedPerUID,
		MaxAuthedPerIP:  cfg.MaxAuthedPerIP,
		Logger:          cfg.Logger,
	})
	_, tr := gatewaytest.Start(t, serverOptions(h, cfg)...)
	return h, tr
}

func connect(t *testing.T, tr *gatewaytest.Transport, remote string) *gatewaytest.Peer {
	t.Helper()
	p, err := tr.Connect(remote)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(p.Close)
	return p
}

func mustEncode(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return b
}

func errorOf(t *testing.T, f *gwx.Frame) *gatewayv1.Error {
	t.Helper()
	e := &gatewayv1.Error{}
	if err := proto.Unmarshal(f.Payload, e); err != nil {
		t.Fatalf("decode Error (cmd %d) from %q: %v", f.Cmd, f.Payload, err)
	}
	return e
}

func ackOf(t *testing.T, f *gwx.Frame) *gatewayv1.SendAck {
	t.Helper()
	a := &gatewayv1.SendAck{}
	if err := proto.Unmarshal(f.Payload, a); err != nil {
		t.Fatalf("decode SendAck (cmd %d) from %q: %v", f.Cmd, f.Payload, err)
	}
	return a
}

func kickOf(t *testing.T, f *gwx.Frame) *gatewayv1.Kick {
	t.Helper()
	k := &gatewayv1.Kick{}
	if err := proto.Unmarshal(f.Payload, k); err != nil {
		t.Fatalf("decode Kick (cmd %d) from %q: %v", f.Cmd, f.Payload, err)
	}
	return k
}

func authOKOf(t *testing.T, f *gwx.Frame) *gatewayv1.AuthOK {
	t.Helper()
	a := &gatewayv1.AuthOK{}
	if err := proto.Unmarshal(f.Payload, a); err != nil {
		t.Fatalf("decode AuthOK (cmd %d) from %q: %v", f.Cmd, f.Payload, err)
	}
	return a
}

func recv(t *testing.T, p *gatewaytest.Peer) *gwx.Frame {
	t.Helper()
	f, err := p.Recv(time.Second)
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	return f
}

func auth(t *testing.T, p *gatewaytest.Peer, token, device string) {
	t.Helper()
	if err := p.Send(&gwx.Frame{
		Cmd: CmdAuth, Seq: 1,
		Payload: mustEncode(t, &gatewayv1.AuthRequest{Token: token, Device: device}),
	}); err != nil {
		t.Fatalf("send auth: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdAuthOK {
		t.Fatalf("auth reply = cmd %d payload %q, want CmdAuthOK", f.Cmd, f.Payload)
	}
	// 必须回 uid:客户端要靠它确认自己以什么身份在线(顶号/多端场景)。
	if ok := authOKOf(t, f); ok.Uid == 0 {
		t.Fatal("AuthOK must carry the uid")
	}
}

// ---------- tests ----------

func TestSendBeforeAuthIsRejected(t *testing.T) {
	sender := &fakeSender{res: Result{Seq: 1}}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.0.0.1:1000")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 9,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "c1", Cmid: "m1", Body: []byte("hi")}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}

	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if f.Seq != 9 {
		t.Fatalf("seq = %d, want 9 (回显请求的关联号)", f.Seq)
	}
	if e := errorOf(t, f); e.Code != CodeUnauthed {
		t.Fatalf("code = %q, want %q", e.Code, CodeUnauthed)
	}
	if n := sender.count(); n != 0 {
		t.Fatalf("sender called %d times before auth", n)
	}

	// 连接必须保持存活:客户端还有机会补认证。
	select {
	case <-p.Done():
		t.Fatal("connection must stay alive after an unauthed send")
	default:
	}
}

func TestAuthFailureKeepsConnectionAlive(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "10.0.0.2:1000")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdAuth, Seq: 3,
		Payload: mustEncode(t, &gatewayv1.AuthRequest{Token: "wrong", Device: "ios"}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if e := errorOf(t, f); e.Code != CodeAuthFailed {
		t.Fatalf("code = %q, want %q", e.Code, CodeAuthFailed)
	}

	// 允许换 token 重试。
	auth(t, p, "tk-1", "ios")
}

func TestAuthThenSendGetsSeq(t *testing.T) {
	sender := &fakeSender{res: Result{Seq: 42}}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.0.0.3:1000")

	auth(t, p, "tk-1", "web")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 100,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "conv-a", Cmid: "cmid-1", Body: []byte("hello")}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdSendAck {
		t.Fatalf("cmd = %d, want CmdSendAck (payload %q)", f.Cmd, f.Payload)
	}
	if f.Seq != 100 {
		t.Fatalf("seq = %d, want 100", f.Seq)
	}
	ack := ackOf(t, f)
	if ack.Seq != 42 || ack.Dup || ack.Cmid != "cmid-1" {
		t.Fatalf("ack = %+v", ack)
	}

	out, ok := sender.last()
	if !ok {
		t.Fatal("sender not called")
	}
	// Sender 必须是认证后的 uid,不能是客户端自报的值;Device 来自会话绑定。
	if out.Sender != "7" || out.Device != "web" {
		t.Fatalf("outbound sender = %q, device = %q, want \"7\", \"web\"", out.Sender, out.Device)
	}
	if out.Conv != "conv-a" || out.Cmid != "cmid-1" || string(out.Body) != "hello" {
		t.Fatalf("outbound = %+v", out)
	}
}

func TestDuplicateAckCarriesDupFlag(t *testing.T) {
	sender := &fakeSender{res: Result{Seq: 42, Dup: true}}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.0.0.4:1000")
	auth(t, p, "tk-1", "web")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 5,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "c", Cmid: "m", Body: []byte("x")}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	ack := ackOf(t, recv(t, p))
	if ack.Seq != 42 || !ack.Dup {
		t.Fatalf("ack = %+v, want seq 42 dup true", ack)
	}
}

func TestSendTimeoutClosesConnection(t *testing.T) {
	sender := &fakeSender{err: context.DeadlineExceeded}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.0.0.5:1000")
	auth(t, p, "tk-1", "web")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 7,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "c", Cmid: "m", Body: []byte("x")}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if e := errorOf(t, f); e.Code != CodeTimeout {
		t.Fatalf("code = %q, want %q", e.Code, CodeTimeout)
	}
	// 无法确定这条是否已分配 seq,必须收口而不是继续处理下一帧。
	if err := p.WaitClosed(t, time.Second); err == nil {
		t.Fatal("connection must be closed after an unanswered send")
	}
}

func TestBadPayloadDoesNotKillConnection(t *testing.T) {
	sender := &fakeSender{}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.0.0.6:1000")
	auth(t, p, "tk-1", "web")

	if err := p.Send(&gwx.Frame{Cmd: CmdSend, Seq: 1, Payload: []byte("{not json")}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if e := errorOf(t, recv(t, p)); e.Code != CodeBadRequest {
		t.Fatalf("code = %q, want %q", e.Code, CodeBadRequest)
	}

	// 缺 conv
	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 2, Payload: mustEncode(t, &gatewayv1.SendRequest{Cmid: "m"}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if e := errorOf(t, recv(t, p)); e.Code != CodeBadRequest {
		t.Fatalf("code = %q, want %q", e.Code, CodeBadRequest)
	}

	// 连接仍然可用:畸形帧是客户端 bug,不是断连理由。
	if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 3}); err != nil {
		t.Fatalf("send ping: %v", err)
	}
	if f := recv(t, p); f.Cmd != CmdPong {
		t.Fatalf("cmd = %d, want CmdPong", f.Cmd)
	}
}

func TestPingPong(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "10.0.0.7:1000")
	auth(t, p, "tk-2", "android")

	if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 77}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdPong || f.Seq != 77 {
		t.Fatalf("reply = cmd %d seq %d, want CmdPong seq 77", f.Cmd, f.Seq)
	}
}

func TestSameDeviceLoginKicksOldSession(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	old := connect(t, tr, "10.0.0.8:1000")
	auth(t, old, "tk-1", "ios")

	fresh := connect(t, tr, "10.0.0.9:1000")
	auth(t, fresh, "tk-1", "ios") // 同 uid 同 device:顶号

	f := recv(t, old)
	if f.Cmd != CmdKick {
		t.Fatalf("old session got cmd %d, want CmdKick", f.Cmd)
	}
	if k := kickOf(t, f); k.Reason == "" {
		t.Fatal("Kick must carry a reason")
	}
	if err := old.WaitClosed(t, time.Second); err == nil {
		t.Fatal("old session must be closed after being displaced")
	}

	// 新连接不受影响。
	if err := fresh.Send(&gwx.Frame{Cmd: CmdPing, Seq: 2}); err != nil {
		t.Fatalf("send ping: %v", err)
	}
	if f := recv(t, fresh); f.Cmd != CmdPong {
		t.Fatalf("fresh reply cmd = %d, want CmdPong", f.Cmd)
	}
}

func TestDifferentDeviceIsNotKicked(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	phone := connect(t, tr, "10.0.0.10:1000")
	auth(t, phone, "tk-1", "ios")

	web := connect(t, tr, "10.0.0.11:1000")
	auth(t, web, "tk-1", "web")

	// 两端都还能用。
	for _, p := range []*gatewaytest.Peer{phone, web} {
		if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 1}); err != nil {
			t.Fatalf("send ping: %v", err)
		}
		if f := recv(t, p); f.Cmd != CmdPong {
			t.Fatalf("reply cmd = %d, want CmdPong", f.Cmd)
		}
	}
}

func TestInvalidFromSequencer(t *testing.T) {
	sender := &fakeSender{res: Result{Invalid: true}}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.0.0.12:1000")
	auth(t, p, "tk-1", "web")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 1,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "c", Cmid: "m", Body: []byte("x")}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if e := errorOf(t, recv(t, p)); e.Code != CodeBadRequest {
		t.Fatalf("code = %q, want %q", e.Code, CodeBadRequest)
	}
	// 被 sequencer 拒绝是单条消息的问题,不是连接的问题。
	if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 2}); err != nil {
		t.Fatalf("send ping: %v", err)
	}
	if f := recv(t, p); f.Cmd != CmdPong {
		t.Fatalf("cmd = %d, want CmdPong", f.Cmd)
	}
}

func TestReauthIsRejected(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "10.0.0.13:1000")
	auth(t, p, "tk-1", "web")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdAuth, Seq: 2,
		Payload: mustEncode(t, &gatewayv1.AuthRequest{Token: "tk-2", Device: "ios"}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	// 已认证的连接不能靠重发 Auth 改身份:那等于绕过顶号与配额。
	if e := errorOf(t, recv(t, p)); e.Code != CodeBadRequest {
		t.Fatalf("code = %q, want %q", e.Code, CodeBadRequest)
	}
}

func TestUnsupportedProtocolVersion(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "10.0.0.15:1000")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdAuth, Seq: 1,
		Payload: mustEncode(t, &gatewayv1.AuthRequest{
			Token: "tk-1", Device: "web", Proto: maxProtocolVersion + 1,
		}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	// 版本不兼容是客户端的问题,且必须能和其他错误区分开:客户端要提示升级,
	// 而不是重试。连接不断,由 reaper 的 AuthTimeout 兜底收掉。
	if e := errorOf(t, recv(t, p)); e.Code != CodeUnsupportedProto {
		t.Fatalf("code = %v, want %v", e.Code, CodeUnsupportedProto)
	}
}

func TestZeroProtoIsTreatedAsV1(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "10.0.0.16:1000")
	// 老客户端不会填 proto,必须按 1 处理而不是判成 0 号非法版本。
	auth(t, p, "tk-1", "web")
}

func TestStatsCounts(t *testing.T) {
	sender := &fakeSender{res: Result{Seq: 1}}
	h, tr := start(t, testConfig(), sender)

	p := connect(t, tr, "10.0.0.14:1000")
	auth(t, p, "tk-1", "web")
	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 1,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "c", Cmid: "m", Body: []byte("x")}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	recv(t, p)

	authed, sent, failed := h.Stats()
	if authed < 1 || sent < 1 || failed != 0 {
		t.Fatalf("stats = authed %d sent %d failed %d", authed, sent, failed)
	}
}

func TestStaticTokensRejectsEmpty(t *testing.T) {
	var s StaticTokens = map[string]int64{"": 9}
	if _, err := s.Authenticate(context.Background(), "", "d1"); !errors.Is(err, ErrAuthFailed) {
		t.Fatalf("empty token must be rejected, got %v", err)
	}
	if uid, err := s.Authenticate(context.Background(), "nope", "d1"); !errors.Is(err, ErrAuthFailed) || uid != 0 {
		t.Fatalf("unknown token = (%d, %v)", uid, err)
	}
}
