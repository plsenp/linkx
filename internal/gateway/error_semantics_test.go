package gateway

import (
	"testing"
	"time"

	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/gatewaytest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

func sendFrame(t *testing.T, p *gatewaytest.Peer, seq uint32) {
	t.Helper()
	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: seq,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "c", Cmid: "m", Body: []byte("x")}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
}

// TestSendNotWrittenKeepsConnection 验证「确定未写」的错误语义:
// 校验组件故障(FailedPrecondition)回 RETRY 错误帧并保持连接,客户端可以
// 继续发下一条 —— 不能因为一次 PG 抖动把整条连接打断。
func TestSendNotWrittenKeepsConnection(t *testing.T) {
	sender := &fakeSender{err: status.Error(codes.FailedPrecondition, "validate: pg down")}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.3.0.1:1000")
	auth(t, p, "tk-1", "web")

	sendFrame(t, p, 1)
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if e := errorOf(t, f); e.Code != CodeRetry {
		t.Fatalf("code = %q, want %q", e.Code, CodeRetry)
	}

	// 连接必须还活着:再发一条仍被处理(仍是 RETRY,而不是连接关闭)。
	sendFrame(t, p, 2)
	f2 := recv(t, p)
	if f2.Cmd != CmdError {
		t.Fatalf("second send: cmd = %d, want CmdError", f2.Cmd)
	}
	if e := errorOf(t, f2); e.Code != CodeRetry {
		t.Fatalf("second send: code = %q, want %q", e.Code, CodeRetry)
	}
}

// TestSendInvalidArgumentKeepsConnection 验证 sequencer 判畸形(InvalidArgument)
// 也按「确定未写」处理:一条畸形记录不该打断整条连接。
func TestSendInvalidArgumentKeepsConnection(t *testing.T) {
	sender := &fakeSender{err: status.Error(codes.InvalidArgument, "sequencer rejected record as malformed")}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.3.0.2:1000")
	auth(t, p, "tk-1", "web")

	sendFrame(t, p, 1)
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if e := errorOf(t, f); e.Code != CodeRetry {
		t.Fatalf("code = %q, want %q", e.Code, CodeRetry)
	}
	// 连接保持:还能正常收发(Ping/Pong)。
	if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 99}); err != nil {
		t.Fatalf("connection must stay open for a not-written error: %v", err)
	}
	if f := recv(t, p); f.Cmd != CmdPong {
		t.Fatalf("ping reply = cmd %d, want CmdPong", f.Cmd)
	}
}

// TestSendMaybeWrittenClosesConnection 验证「可能已写」仍断连:
// 继续处理后续帧会让确认顺序与 seq 顺序错位。
func TestSendMaybeWrittenClosesConnection(t *testing.T) {
	sender := &fakeSender{err: status.Error(codes.Unavailable, "deliver: reply timeout")}
	_, tr := start(t, testConfig(), sender)
	p := connect(t, tr, "10.3.0.3:1000")
	auth(t, p, "tk-1", "web")

	sendFrame(t, p, 1)
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}
	if e := errorOf(t, f); e.Code != CodeTimeout {
		t.Fatalf("code = %q, want %q", e.Code, CodeTimeout)
	}
	if err := p.WaitClosed(t, time.Second); err == nil {
		t.Fatal("connection must be closed after a maybe-written error")
	}
}
