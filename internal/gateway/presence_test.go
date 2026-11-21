package gateway

// 在线状态的钩子接线:OnAuthed 注册、OnClose 注销。
//
// 这里用 fake presence 验证「什么时候调、调了几次、失败怎么处理」;
// Redis 那侧的行为(hash field、TTL、去重)在 presence 包自己的测试里。

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/plsenp/gwx"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

type fakePresence struct {
	mu       sync.Mutex
	online   map[string]int64 // sid → uid
	unreg    []string
	order    []string // 调用序列,用于断言认证与注册的先后
	regErr   error
	unregErr error
}

func newFakePresence() *fakePresence {
	return &fakePresence{online: make(map[string]int64)}
}

func (f *fakePresence) Register(_ context.Context, uid int64, sid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.order = append(f.order, "reg:"+sid)
	if f.regErr != nil {
		return f.regErr
	}
	f.online[sid] = uid
	return nil
}

func (f *fakePresence) Unregister(_ context.Context, uid int64, sid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.order = append(f.order, "unreg:"+sid)
	f.unreg = append(f.unreg, sid)
	if f.unregErr != nil {
		return f.unregErr
	}
	delete(f.online, sid)
	return nil
}

func (f *fakePresence) snapshot() map[string]int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int64, len(f.online))
	for k, v := range f.online {
		out[k] = v
	}
	return out
}

func (f *fakePresence) unregistered() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.unreg...)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timeout waiting for %s", what)
}

func TestPresenceRegisteredOnAuth(t *testing.T) {
	pres := newFakePresence()
	cfg := testConfig()
	cfg.Presence = pres
	_, tr := start(t, cfg, &fakeSender{})

	p := connect(t, tr, "10.0.0.1:1111")
	auth(t, p, "tk-1", "web")

	online := pres.snapshot()
	if len(online) != 1 {
		t.Fatalf("online = %d sessions, want 1", len(online))
	}
	for sid, uid := range online {
		if uid != 7 {
			t.Fatalf("registered uid = %d, want 7", uid)
		}
		// field 必须是 gwx 的会话 ID(32 位 hex),不能是日志用的短 id ——
		// 注销时靠它精确匹配自己那一行。
		if len(sid) != 32 {
			t.Fatalf("sid %q is %d chars, want 32 hex (gwx SessionID)", sid, len(sid))
		}
	}
}

func TestPresenceUnregisteredOnClose(t *testing.T) {
	pres := newFakePresence()
	cfg := testConfig()
	cfg.Presence = pres
	_, tr := start(t, cfg, &fakeSender{})

	p := connect(t, tr, "10.0.0.2:2222")
	auth(t, p, "tk-1", "web")
	if len(pres.snapshot()) != 1 {
		t.Fatal("precondition: not registered")
	}

	p.Close()
	waitFor(t, "unregister to run", func() bool { return len(pres.unregistered()) == 1 })

	// 注销的必须是注册时那个 sid,不能是别的。
	if got := pres.unregistered()[0]; got == "" {
		t.Fatal("unregistered an empty sid")
	}
	if len(pres.snapshot()) != 0 {
		t.Fatalf("still online after close: %v", pres.snapshot())
	}
}

// 未认证的连接从来没注册过,关闭时不该打一次 Redis。
func TestPresenceSkipsUnauthedConnections(t *testing.T) {
	pres := newFakePresence()
	cfg := testConfig()
	cfg.Presence = pres
	_, tr := start(t, cfg, &fakeSender{})

	p := connect(t, tr, "10.0.0.3:3333")
	p.Close()

	// 等连接真的收口,再断言「什么都没发生」。
	_ = p.WaitClosed(t, 2*time.Second)
	time.Sleep(20 * time.Millisecond)
	if got := pres.unregistered(); len(got) != 0 {
		t.Fatalf("unauthed connection triggered %d unregisters: %v", len(got), got)
	}
}

// 注册失败不能让认证失败:在线状态是推送路由,不是访问控制。
// 连接必须保持在线、能正常收发。
func TestPresenceRegisterFailureDoesNotBlockAuth(t *testing.T) {
	pres := newFakePresence()
	pres.regErr = errors.New("redis: connection refused")
	cfg := testConfig()
	cfg.Presence = pres
	sender := &fakeSender{res: Result{Seq: 42}}
	_, tr := start(t, cfg, sender)

	p := connect(t, tr, "10.0.0.4:4444")
	// auth 内部断言了 AuthOK 带 uid。注册失败却还走到这里,就说明没被拦。
	auth(t, p, "tk-1", "web")

	if len(pres.snapshot()) != 0 {
		t.Fatal("precondition: fake should have failed the register")
	}

	// 连连接后的发送都不受影响。
	if err := p.Send(&gwx.Frame{
		Cmd: CmdSend, Seq: 2,
		Payload: mustEncode(t, &gatewayv1.SendRequest{Conv: "g:1", Cmid: "c1", Body: []byte("hi")}),
	}); err != nil {
		t.Fatalf("send after failed register: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdSendAck {
		t.Fatalf("reply = cmd %d, want CmdSendAck", f.Cmd)
	}
	if ack := ackOf(t, f); ack.Seq != 42 {
		t.Fatalf("seq = %d, want 42", ack.Seq)
	}
}

// 注销失败只打日志:TTL 会兜底。
func TestPresenceUnregisterFailureIsTolerated(t *testing.T) {
	pres := newFakePresence()
	pres.unregErr = errors.New("redis: timeout")
	cfg := testConfig()
	cfg.Presence = pres
	_, tr := start(t, cfg, &fakeSender{})

	p := connect(t, tr, "10.0.0.5:5555")
	auth(t, p, "tk-1", "web")
	p.Close()

	waitFor(t, "unregister attempt", func() bool { return len(pres.unregistered()) == 1 })
}

// 同一用户多端:每条连接一个 field,互不干扰。
func TestPresenceTracksMultipleDevices(t *testing.T) {
	pres := newFakePresence()
	cfg := testConfig()
	cfg.Presence = pres
	_, tr := start(t, cfg, &fakeSender{})

	web := connect(t, tr, "10.0.0.6:6666")
	auth(t, web, "tk-1", "web")
	ios := connect(t, tr, "10.0.0.7:7777")
	auth(t, ios, "tk-1", "ios")

	if got := len(pres.snapshot()); got != 2 {
		t.Fatalf("online = %d, want 2 (multi-device)", got)
	}

	// 关掉一个,另一个必须还在 —— 这正是不用「uid → 单个 sid」的原因。
	web.Close()
	waitFor(t, "web unregister", func() bool { return len(pres.unregistered()) == 1 })
	if got := len(pres.snapshot()); got != 1 {
		t.Fatalf("after closing web: online = %d, want 1", got)
	}

	ios.Close()
	waitFor(t, "ios unregister", func() bool { return len(pres.unregistered()) == 2 })
	if got := len(pres.snapshot()); got != 0 {
		t.Fatalf("after closing both: online = %d, want 0", got)
	}
}
