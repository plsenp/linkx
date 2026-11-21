package pusher

import (
	"context"
	"testing"

	"github.com/plsenp/linkx/internal/deliver"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

func TestDeliverReadReceiptToOther(t *testing.T) {
	pres := &fakePresence{byUID: map[int64][]string{1001: {"gw1"}}}
	cli := &fakeClient{result: Result{Delivered: 1}}
	f := newFanout(t, &fakeMembers{}, pres, cli, testConfig())

	err := f.DeliverReadReceipt(context.Background(), &readv1.ReadReceipt{
		Conv: "p:1001:1002", Uid: 1002, Seq: 9, Ts: 1,
	})
	if err != nil {
		t.Fatalf("deliver: %v", err)
	}
	calls := cli.snapshot()
	if len(calls) != 1 {
		t.Fatalf("push calls = %d, want 1", len(calls))
	}
	c := calls[0]
	if c.msg.Kind != deliver.KindReadReceipt || c.msg.Seq != 0 {
		t.Fatalf("kind=%q seq=%d, want read/0", c.msg.Kind, c.msg.Seq)
	}
	// 收件人是对方(1001),不是 reader(1002) —— 事件里 uid 是读到的人,
	// 收通知的是另一个人。两个角色靠 conv_id 解析,事件不携带收件人。
	if len(c.uids) != 1 || c.uids[0] != 1001 {
		t.Fatalf("uids = %v, want [1001]", c.uids)
	}
}

func TestDeliverReadReceiptReverseDirection(t *testing.T) {
	pres := &fakePresence{byUID: map[int64][]string{1002: {"gw1"}}}
	cli := &fakeClient{result: Result{Delivered: 1}}
	f := newFanout(t, &fakeMembers{}, pres, cli, testConfig())

	if err := f.DeliverReadReceipt(context.Background(), &readv1.ReadReceipt{
		Conv: "p:1001:1002", Uid: 1001, Seq: 4, Ts: 1,
	}); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if calls := cli.snapshot(); len(calls) != 1 || calls[0].uids[0] != 1002 {
		t.Fatalf("uids = %+v, want [1002]", calls)
	}
}

func TestDeliverReadReceiptOfflineIsSilent(t *testing.T) {
	pres := &fakePresence{byUID: map[int64][]string{}}
	cli := &fakeClient{}
	f := newFanout(t, &fakeMembers{}, pres, cli, testConfig())

	// 对方离线是常态:回执不排队,离线方上线后用 GetReads 拉取。
	if err := f.DeliverReadReceipt(context.Background(), &readv1.ReadReceipt{
		Conv: "p:1001:1002", Uid: 1001, Seq: 4, Ts: 1,
	}); err != nil {
		t.Fatalf("offline 不该是错误: %v", err)
	}
	if calls := cli.snapshot(); len(calls) != 0 {
		t.Fatalf("offline 还发起了 push: %+v", calls)
	}
}

func TestDeliverReadReceiptRejectsNonPair(t *testing.T) {
	f := newFanout(t, &fakeMembers{}, &fakePresence{}, &fakeClient{}, testConfig())

	// 群会话不该到达这里(发布端已过滤)。到达即 bug,拒绝到底 ——
	// 「解析失败就推给全体成员」会把群聊回执泄漏成全员广播。
	if err := f.DeliverReadReceipt(context.Background(), &readv1.ReadReceipt{
		Conv: "g:e2e", Uid: 1001, Seq: 4, Ts: 1,
	}); err == nil {
		t.Fatalf("群会话应被拒绝")
	}
}
