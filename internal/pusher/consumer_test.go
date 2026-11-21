package pusher

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/seqmsg"
)

// 这些用例守的是一条实现约束:推送失败后的重试必须作用于内存里的同一批。
// franz-go 的 poll 位置在拉取时已推进,「不提交 + 重新 poll」不会重拉旧批,
// 而后续批次的提交会越过失败批的恢复点。
//
// fake 只替换 GroupMembers:Deliver 的 error 全部来自「算谁该收」这一步,
// 让它失败再走成功,就能在真实代码路径上观察重试,不需要 Kafka。

type flakyMembers struct {
	failures int64 // 前 N 次返回错误;-1 表示永远失败
	calls    atomic.Int64
}

func (f *flakyMembers) ActiveMembers(ctx context.Context, conv string) ([]int64, error) {
	n := f.calls.Add(1)
	if f.failures < 0 || n <= f.failures {
		return nil, errors.New("pg is down")
	}
	// 空群是合法的成功路径:不查在线、不推送,presence/client 留 nil 即可。
	return nil, nil
}

func newTestConsumer(members GroupMembers, budget time.Duration) *Consumer {
	return &Consumer{
		fan: &Fanout{
			members: members,
			cfg:     Config{RetryBudget: budget, RouteTimeout: time.Second},
			log:     testLogger(),
		},
		log: testLogger(),
	}
}

func TestDeliverWithBudgetRetriesSameBatch(t *testing.T) {
	members := &flakyMembers{failures: 2}
	c := newTestConsumer(members, 5*time.Second)
	msgs := []seqmsg.Message{{Conv: "g:1", Seq: 1, Sender: 1001}}

	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("expected the batch to finish, not shutdown")
	}
	if got := members.calls.Load(); got != 3 {
		t.Fatalf("expected 3 attempts (2 failures + 1 success), got %d", got)
	}
	if got := c.fan.c.Dead.Load(); got != 0 {
		t.Fatalf("a batch that eventually succeeded must not be counted as dead, got %d", got)
	}
}

func TestDeliverWithBudgetGivesUpAfterBudget(t *testing.T) {
	members := &flakyMembers{failures: -1}
	// 第一次退避 100ms 后重试;第二次退避 200ms 会超过 150ms 预算 → 放弃。
	c := newTestConsumer(members, 150*time.Millisecond)
	msgs := []seqmsg.Message{{Conv: "g:1", Seq: 1, Sender: 1001}}

	if !c.deliverWithBudget(context.Background(), msgs) {
		t.Fatal("giving up must still commit the batch, not shutdown")
	}
	if got := members.calls.Load(); got != 2 {
		t.Fatalf("expected 2 attempts before giving up, got %d", got)
	}
	if got := c.fan.c.Dead.Load(); got != int64(len(msgs)) {
		t.Fatalf("expected %d dead messages, got %d", len(msgs), got)
	}
}

func TestDeliverWithBudgetStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	members := &cancelOnSecondCall{flakyMembers: flakyMembers{failures: -1}, cancel: cancel}
	c := newTestConsumer(members, 5*time.Second)
	msgs := []seqmsg.Message{{Conv: "g:1", Seq: 1, Sender: 1001}}

	if c.deliverWithBudget(ctx, msgs) {
		t.Fatal("shutdown must not commit the unfinished batch")
	}
	if got := members.calls.Load(); got != 2 {
		t.Fatalf("expected 2 attempts before cancellation, got %d", got)
	}
	if got := c.fan.c.Dead.Load(); got != 0 {
		t.Fatalf("a shutdown batch is not a dead batch, got %d", got)
	}
}

type cancelOnSecondCall struct {
	flakyMembers
	cancel context.CancelFunc
}

func (c *cancelOnSecondCall) ActiveMembers(ctx context.Context, conv string) ([]int64, error) {
	if c.calls.Add(1) == 2 {
		c.cancel()
	}
	return nil, errors.New("pg is down")
}
