package gateway

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/plsenp/gwx"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

type fakeRevoker struct {
	mu    sync.Mutex
	calls []Revoke
	res   Result
	err   error
}

func (f *fakeRevoker) Revoke(_ context.Context, m Revoke) (Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, m)
	if f.err != nil {
		return Result{}, f.err
	}
	return f.res, nil
}

func (f *fakeRevoker) last() (Revoke, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		return Revoke{}, false
	}
	return f.calls[len(f.calls)-1], true
}

func (f *fakeRevoker) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func revokeFrame(t *testing.T, seq uint32, req *gatewayv1.RevokeRequest) *gwx.Frame {
	t.Helper()
	return &gwx.Frame{Cmd: CmdRevoke, Seq: seq, Payload: mustEncode(t, req)}
}

func revokeAckOf(t *testing.T, f *gwx.Frame) *gatewayv1.RevokeAck {
	t.Helper()
	a := &gatewayv1.RevokeAck{}
	if err := proto.Unmarshal(f.Payload, a); err != nil {
		t.Fatalf("decode RevokeAck (cmd %d): %v", f.Cmd, err)
	}
	return a
}

// 撤回的核心契约:uid 取自连接,不取自请求;target_seq 只透传。
func TestRevokeUsesConnectionIdentity(t *testing.T) {
	sender := &fakeSender{res: Result{Seq: 1}}
	rev := &fakeRevoker{res: Result{Seq: 12}}
	cfg := testConfig()
	cfg.Revoker = rev
	_, tr := start(t, cfg, sender)
	p := connect(t, tr, "10.0.0.9:1000")
	auth(t, p, "tk-1", "ios")

	if err := p.Send(revokeFrame(t, 5, &gatewayv1.RevokeRequest{
		Conv: "g:1", Cmid: "r1", TargetSeq: 11,
	})); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdRevokeAck || f.Seq != 5 {
		t.Fatalf("cmd=%d seq=%d, want CmdRevokeAck seq 5", f.Cmd, f.Seq)
	}
	if ack := revokeAckOf(t, f); ack.GetCmid() != "r1" || ack.GetSeq() != 12 {
		t.Fatalf("ack = %+v", ack)
	}

	got, ok := rev.last()
	if !ok {
		t.Fatal("revoker 没被调用")
	}
	if got.Sender != "7" {
		t.Fatalf("sender = %q, want 7(连接上的 uid)", got.Sender)
	}
	if got.TargetSeq != 11 || got.Conv != "g:1" || got.Cmid != "r1" || got.Device != "ios" {
		t.Fatalf("revoke = %+v", got)
	}
	if n := sender.count(); n != 0 {
		t.Fatalf("撤回走到了 Send: %d 次", n)
	}
}

func TestRevokeBadRequest(t *testing.T) {
	rev := &fakeRevoker{res: Result{Seq: 1}}
	cfg := testConfig()
	cfg.Revoker = rev
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.0.0.10:1000")
	auth(t, p, "tk-1", "ios")

	cases := map[string]*gwx.Frame{
		"malformed":   {Cmd: CmdRevoke, Seq: 2, Payload: []byte{0xff}},
		"no conv":     revokeFrame(t, 3, &gatewayv1.RevokeRequest{Cmid: "r", TargetSeq: 1}),
		"no cmid":     revokeFrame(t, 4, &gatewayv1.RevokeRequest{Conv: "g:1", TargetSeq: 1}),
		"zero target": revokeFrame(t, 5, &gatewayv1.RevokeRequest{Conv: "g:1", Cmid: "r"}),
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			if err := p.Send(f); err != nil {
				t.Fatalf("send: %v", err)
			}
			got := recv(t, p)
			if got.Cmd != CmdError {
				t.Fatalf("cmd = %d, want CmdError", got.Cmd)
			}
			if e := errorOf(t, got); e.Code != CodeBadRequest {
				t.Fatalf("code = %v, want BAD_REQUEST", e.Code)
			}
		})
	}
	if n := rev.count(); n != 0 {
		t.Fatalf("畸形请求走到了 revoker: %d 次", n)
	}
}

// 业务拒绝要原样翻译成协议错误码,而不是一律 INTERNAL。
func TestRevokeRejectionMapsCode(t *testing.T) {
	rev := &fakeRevoker{res: Result{Busi: &BusiError{Code: int32(CodeRevokeExpired), Msg: "too old"}}}
	cfg := testConfig()
	cfg.Revoker = rev
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.0.0.11:1000")
	auth(t, p, "tk-1", "ios")

	if err := p.Send(revokeFrame(t, 6, &gatewayv1.RevokeRequest{Conv: "g:1", Cmid: "r1", TargetSeq: 3})); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if e := errorOf(t, f); e.Code != CodeRevokeExpired {
		t.Fatalf("code = %v, want %v", e.Code, CodeRevokeExpired)
	}

	// 拒绝不是连接级错误:客户端改一下就能重试别的东西。
	select {
	case <-p.Done():
		t.Fatal("撤回被拒后连接被关闭")
	default:
	}
}

// 与 Send 刻意不同:失败不断连接。
//
// Send 失败时那条记录的状态不可知,继续处理后续帧会让确认顺序与 seq 顺序
// 错位;撤回失败就是没成,同 cmid 重发会命中去重。为一次超时踢掉连接,
// 代价远大于收益。
func TestRevokeFailureKeepsConnection(t *testing.T) {
	rev := &fakeRevoker{err: errors.New("ingress down")}
	cfg := testConfig()
	cfg.Revoker = rev
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.0.0.12:1000")
	auth(t, p, "tk-1", "ios")

	if err := p.Send(revokeFrame(t, 7, &gatewayv1.RevokeRequest{Conv: "g:1", Cmid: "r1", TargetSeq: 3})); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError || errorOf(t, f).Code != CodeTimeout {
		t.Fatalf("cmd=%d code=%v, want CmdError/TIMEOUT", f.Cmd, errorOf(t, f).Code)
	}
	// 等调度器一拍,确认关闭不是「还没发生」。
	select {
	case <-p.Done():
		t.Fatal("撤回超时后连接被关闭")
	case <-time.After(50 * time.Millisecond):
	}

	// 连接还能用:再发一帧 ping 应当有回应。
	if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 8}); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if got := recv(t, p); got.Cmd != CmdPong {
		t.Fatalf("cmd = %d, want CmdPong", got.Cmd)
	}
}

func TestRevokeUnavailableWithoutRevoker(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "10.0.0.13:1000")
	auth(t, p, "tk-1", "ios")

	if err := p.Send(revokeFrame(t, 9, &gatewayv1.RevokeRequest{Conv: "g:1", Cmid: "r1", TargetSeq: 3})); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError || errorOf(t, f).Code != CodeInternal {
		t.Fatalf("cmd=%d code=%v, want CmdError/INTERNAL", f.Cmd, errorOf(t, f).Code)
	}
}
