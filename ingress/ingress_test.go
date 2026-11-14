package ingress

import (
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/plsenp/linkx/gateway"
)

func testIngress() *Ingress {
	return &Ingress{
		prefix:  "_INBOX.linkx.test",
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		waiters: make(map[string]chan gateway.Result),
	}
}

func TestOnReplyDispatchesByRequestID(t *testing.T) {
	i := testIngress()
	ch := make(chan gateway.Result, 1)
	i.waiters["7"] = ch

	i.onReply(&nats.Msg{
		Subject: "_INBOX.linkx.test.7",
		Data:    []byte(`{"st":0,"seq":123,"dup":true}`),
	})

	select {
	case r := <-ch:
		if r.Seq != 123 || !r.Dup || r.Invalid {
			t.Fatalf("result = %+v, want seq 123 dup true", r)
		}
	case <-time.After(time.Second):
		t.Fatal("reply not dispatched")
	}
}

func TestOnReplyMarksInvalidStatus(t *testing.T) {
	i := testIngress()
	ch := make(chan gateway.Result, 1)
	i.waiters["1"] = ch

	i.onReply(&nats.Msg{
		Subject: "_INBOX.linkx.test.1",
		Data:    []byte(`{"st":1,"seq":0,"dup":false}`),
	})
	if r := <-ch; !r.Invalid {
		t.Fatalf("result = %+v, want Invalid", r)
	}
}

func TestOnReplyIgnoresLateOrUnknown(t *testing.T) {
	i := testIngress()
	// 没有对应的 waiter(请求已超时)不能 panic,也不能阻塞。
	i.onReply(&nats.Msg{Subject: "_INBOX.linkx.test.99", Data: []byte(`{"st":0,"seq":1}`)})
	// subject 不在前缀下,直接丢弃。
	i.onReply(&nats.Msg{Subject: "other.subject", Data: []byte(`{"st":0,"seq":1}`)})
	// 畸形 payload:记录日志后丢弃。
	ch := make(chan gateway.Result, 1)
	i.waiters["5"] = ch
	i.onReply(&nats.Msg{Subject: "_INBOX.linkx.test.5", Data: []byte(`not json`)})

	select {
	case r := <-ch:
		t.Fatalf("malformed reply must not be dispatched, got %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
}
