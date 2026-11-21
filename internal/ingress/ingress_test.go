package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/plsenp/linkx/internal/deliver"
)

func testIngress() *Ingress {
	return &Ingress{
		prefix:  "_INBOX.linkx.test",
		log:     slog.New(slog.NewTextHandler(io.Discard, nil)),
		waiters: make(map[string]chan deliver.Result),
	}
}

func TestOnReplyDispatchesByRequestID(t *testing.T) {
	i := testIngress()
	ch := make(chan deliver.Result, 1)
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
	ch := make(chan deliver.Result, 1)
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
	ch := make(chan deliver.Result, 1)
	i.waiters["5"] = ch
	i.onReply(&nats.Msg{Subject: "_INBOX.linkx.test.5", Data: []byte(`not json`)})

	select {
	case r := <-ch:
		t.Fatalf("malformed reply must not be dispatched, got %+v", r)
	case <-time.After(50 * time.Millisecond):
	}
}

// awaitReply 必须有上限:produce 成功了但没有 seq 回复时,Send 不能无限等。
// 用直接构造的 Ingress 测,不需要 Kafka/NATS。
func TestAwaitReplyTimesOut(t *testing.T) {
	i := testIngress()
	ch := make(chan deliver.Result) // 永远不会有人写

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := i.awaitReply(ctx, ch); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("awaitReply err = %v, want DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("awaitReply took %s, timeout did not apply", elapsed)
	}
}

func TestAwaitReplyReturnsResult(t *testing.T) {
	i := testIngress()
	ch := make(chan deliver.Result, 1)
	ch <- deliver.Result{Seq: 42}

	r, err := i.awaitReply(context.Background(), ch)
	if err != nil || r.Seq != 42 {
		t.Fatalf("awaitReply = %+v, %v; want seq 42", r, err)
	}
}
