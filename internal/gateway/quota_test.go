package gateway

import (
	"testing"
	"time"

	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/gatewaytest"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// sendAuth 只发认证请求,不期望 AuthOK —— 用于断言「连接被配额拒绝」。
func sendAuth(t *testing.T, p *gatewaytest.Peer, token, device string) {
	t.Helper()
	if err := p.Send(&gwx.Frame{
		Cmd: CmdAuth, Seq: 1,
		Payload: mustEncode(t, &gatewayv1.AuthRequest{Token: token, Device: device}),
	}); err != nil {
		t.Fatalf("send auth: %v", err)
	}
}

// TestAuthedPerUIDQuota 验证「同 uid 多 device 超限被拒」:
// device 由客户端自报,不设每 uid 上限时一个 token 换 device 就能无限建连。
func TestAuthedPerUIDQuota(t *testing.T) {
	cfg := testConfig()
	cfg.MaxAuthedPerUID = 2
	h, tr := start(t, cfg, nil)

	p1 := connect(t, tr, "10.0.0.1:1001")
	auth(t, p1, "tk-1", "phone")
	p2 := connect(t, tr, "10.0.0.2:1002")
	auth(t, p2, "tk-1", "web")

	p3 := connect(t, tr, "10.0.0.3:1003")
	sendAuth(t, p3, "tk-1", "pad")
	if _, err := p3.Recv(500 * time.Millisecond); err == nil {
		t.Fatal("third device must be rejected and the connection closed")
	}

	if now, rejected := h.ConnStats(); now != 2 || rejected != 1 {
		t.Fatalf("conn stats = (now %d, rejected %d), want (2, 1)", now, rejected)
	}

	// 关掉一个连接后配额释放:同一个 device 可以再连。
	p2.Close()
	<-p2.Done()
	p4 := connect(t, tr, "10.0.0.4:1004")
	auth(t, p4, "tk-1", "web")
	if now, _ := h.ConnStats(); now != 2 {
		t.Fatalf("authed now = %d, want 2 after reconnect", now)
	}
}

// TestAuthedPerIPQuota 验证「同 IP 多 uid 超限被拒」。
func TestAuthedPerIPQuota(t *testing.T) {
	cfg := testConfig()
	cfg.MaxAuthedPerIP = 1
	h, tr := start(t, cfg, nil)

	p1 := connect(t, tr, "10.0.0.9:2001")
	auth(t, p1, "tk-1", "phone")

	// 不同 uid、同一来源 IP:被拒。
	p2 := connect(t, tr, "10.0.0.9:2002")
	sendAuth(t, p2, "tk-2", "phone")
	if _, err := p2.Recv(500 * time.Millisecond); err == nil {
		t.Fatal("second uid from the same IP must be rejected")
	}
	if now, rejected := h.ConnStats(); now != 1 || rejected != 1 {
		t.Fatalf("conn stats = (now %d, rejected %d), want (1, 1)", now, rejected)
	}

	// 不同 IP 不受影响。
	p3 := connect(t, tr, "10.0.0.10:2003")
	auth(t, p3, "tk-2", "phone")
}

// TestAuthedGlobalQuota 验证全局已认证连接上限。
func TestAuthedGlobalQuota(t *testing.T) {
	cfg := testConfig()
	cfg.MaxAuthed = 1
	h, tr := start(t, cfg, nil)

	p1 := connect(t, tr, "10.0.0.11:3001")
	auth(t, p1, "tk-1", "phone")

	p2 := connect(t, tr, "10.0.0.12:3002")
	sendAuth(t, p2, "tk-2", "phone")
	if _, err := p2.Recv(500 * time.Millisecond); err == nil {
		t.Fatal("second authed connection must be rejected by the global limit")
	}
	if now, rejected := h.ConnStats(); now != 1 || rejected != 1 {
		t.Fatalf("conn stats = (now %d, rejected %d), want (1, 1)", now, rejected)
	}
}

// TestAuthedQuotaReleasedOnClose 验证配额随连接关闭归还,不会被拒绝路径或
// 顶号路径泄漏(泄漏会让可用连接数单调下降)。
func TestAuthedQuotaReleasedOnClose(t *testing.T) {
	cfg := testConfig()
	cfg.MaxAuthed = 2
	h, tr := start(t, cfg, nil)

	p1 := connect(t, tr, "10.0.0.21:4001")
	auth(t, p1, "tk-1", "phone")
	p2 := connect(t, tr, "10.0.0.22:4002")
	auth(t, p2, "tk-2", "phone")
	if now, _ := h.ConnStats(); now != 2 {
		t.Fatalf("authed now = %d, want 2", now)
	}

	p1.Close()
	<-p1.Done()
	if now, _ := h.ConnStats(); now != 1 {
		t.Fatalf("authed now = %d after close, want 1", now)
	}

	p3 := connect(t, tr, "10.0.0.23:4003")
	auth(t, p3, "tk-1", "phone")
	if now, _ := h.ConnStats(); now != 2 {
		t.Fatalf("authed now = %d after reconnect, want 2", now)
	}
}
