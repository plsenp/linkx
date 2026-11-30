package conv_test

// outbox 与状态的事务性。这是「状态变了但通知没发」和「通知发了但状态没变」
// 两种事故的唯一防线,必须验证到。

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

func countOutbox(t *testing.T, h harness, convID string) int {
	t.Helper()
	var n int
	if err := h.pool.QueryRow(context.Background(),
		"SELECT count(*) FROM conv_outbox WHERE conv_id = $1", convID).Scan(&n); err != nil {
		t.Fatalf("count outbox: %v", err)
	}
	return n
}

func lastEvent(t *testing.T, h harness, convID string) *convv1.ConvEvent {
	t.Helper()
	var payload []byte
	if err := h.pool.QueryRow(context.Background(),
		"SELECT payload FROM conv_outbox WHERE conv_id = $1 ORDER BY id DESC LIMIT 1",
		convID).Scan(&payload); err != nil {
		t.Fatalf("load last event: %v", err)
	}
	e := &convv1.ConvEvent{}
	if err := proto.Unmarshal(payload, e); err != nil {
		t.Fatalf("unmarshal event: %v", err)
	}
	return e
}

func TestOutboxWrittenWithState(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	const g = "g:ob"

	if err := h.st.CreateConv(ctx, g, "", 1); err != nil {
		t.Fatalf("create: %v", err)
	}
	// 建群不写事件:组里只有 owner,没有别人的时间线需要通知。
	if n := countOutbox(t, h, g); n != 0 {
		t.Fatalf("create wrote %d events, want 0", n)
	}

	// 加人写一条。
	if err := h.st.AddMember(ctx, g, 1, 2); err != nil {
		t.Fatalf("add: %v", err)
	}
	if n := countOutbox(t, h, g); n != 1 {
		t.Fatalf("after add: %d events, want 1", n)
	}
	if e := lastEvent(t, h, g); e.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED ||
		e.GetActorUid() != 1 || e.GetTargetUid() != 2 || e.GetConvId() != g {
		t.Fatalf("joined event = %+v", e)
	}

	// 重复加人是幂等的:不该在时间线上刷出第二条「加入群聊」。
	if err := h.st.AddMember(ctx, g, 1, 2); err != nil {
		t.Fatalf("add again: %v", err)
	}
	if n := countOutbox(t, h, g); n != 1 {
		t.Fatalf("idempotent add wrote an event: %d", n)
	}

	// 踢人:类型与 actor 都要对。
	if changed, err := h.st.RemoveMember(ctx, g, 1, 2, true); err != nil || !changed {
		t.Fatalf("kick: changed=%v err=%v", changed, err)
	}
	if e := lastEvent(t, h, g); e.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_KICKED ||
		e.GetActorUid() != 1 || e.GetTargetUid() != 2 {
		t.Fatalf("kicked event = %+v", e)
	}

	// 重复踢返回 false,且不写事件。
	if changed, err := h.st.RemoveMember(ctx, g, 1, 2, true); err != nil || changed {
		t.Fatalf("second kick: changed=%v err=%v", changed, err)
	}
	if n := countOutbox(t, h, g); n != 2 {
		t.Fatalf("after idempotent kick: %d events, want 2", n)
	}

	// 加回来再禁言。
	if err := h.st.AddMember(ctx, g, 1, 2); err != nil {
		t.Fatalf("re-add: %v", err)
	}
	until := time.Now().Add(time.Hour)
	if changed, err := h.st.SetMute(ctx, g, 1, 2, until, "flood"); err != nil || !changed {
		t.Fatalf("mute: changed=%v err=%v", changed, err)
	}
	if e := lastEvent(t, h, g); e.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_MUTED ||
		e.GetUntilMs() != until.UnixMilli() || e.GetReason() != "flood" {
		t.Fatalf("muted event = %+v", e)
	}

	// until 为零是解禁,事件类型要跟着变。
	if changed, err := h.st.SetMute(ctx, g, 1, 2, time.Time{}, ""); err != nil || !changed {
		t.Fatalf("unmute: changed=%v err=%v", changed, err)
	}
	if e := lastEvent(t, h, g); e.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_UNMUTED {
		t.Fatalf("unmuted event = %+v", e)
	}

	// 解散。
	if changed, err := h.st.DissolveConv(ctx, g, 1); err != nil || !changed {
		t.Fatalf("dissolve: changed=%v err=%v", changed, err)
	}
	if e := lastEvent(t, h, g); e.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_DISSOLVED {
		t.Fatalf("dissolved event = %+v", e)
	}
}

// TestStateRollsBackWhenOutboxFails 把 outbox 表改名,让事件写入必然失败。
// 状态必须跟着回滚 —— 否则群里会出现一个「没有任何事件记录」的成员,
// 而其他实例的时间线上什么都没有。
//
// 这条用例是 inTx 的存在理由。拆开成「先提交状态、再写 outbox」时它会挂。
func TestStateRollsBackWhenOutboxFails(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	const g = "g:rb"

	if err := h.st.CreateConv(ctx, g, "", 1); err != nil {
		t.Fatalf("create: %v", err)
	}

	if _, err := h.pool.Exec(ctx, "ALTER TABLE conv_outbox RENAME TO conv_outbox_off"); err != nil {
		t.Fatalf("rename outbox: %v", err)
	}
	t.Cleanup(func() {
		_, _ = h.pool.Exec(context.Background(), "ALTER TABLE conv_outbox_off RENAME TO conv_outbox")
	})

	if err := h.st.AddMember(ctx, g, 1, 2); err == nil {
		t.Fatal("AddMember succeeded with an unusable outbox; state and event are not in one transaction")
	}

	v, err := h.st.LoadMemberView(ctx, g, 2)
	if err != nil {
		t.Fatalf("load after rollback: %v", err)
	}
	if v.HasRecord() {
		t.Fatalf("member row survived a failed outbox write: %+v", v)
	}

	// 规则层也必须看到「没这个人」。
	h.wantReject(t, 2, g, ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP)
}

func TestBanDoesNotWriteOutbox(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	const g = "g:ban"

	if err := h.st.CreateConv(ctx, g, "", 1); err != nil {
		t.Fatalf("create: %v", err)
	}
	before := countOutbox(t, h, g)

	// 封禁是全局的,不属于任何会话的时间线。
	if err := h.st.Ban(ctx, 1, time.Time{}, "spam"); err != nil {
		t.Fatalf("ban: %v", err)
	}
	if n := countOutbox(t, h, g); n != before {
		t.Fatalf("ban wrote %d events, want %d", n, before)
	}

	// 但校验要立刻看到封禁。
	h.wantReject(t, 1, g, ingressv1.BusiCode_BUSI_CODE_BLOCKED)
}

// 已投递的记录不该被重复扫描。
func TestOutboxMarkSentRemovesFromQueue(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	const g = "g:q"

	if err := h.st.CreateConv(ctx, g, "", 1); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := h.st.AddMember(ctx, g, 1, 2); err != nil {
		t.Fatalf("add: %v", err)
	}

	rows, err := h.st.LoadUnsentOutbox(ctx, 10)
	if err != nil || len(rows) != 1 {
		t.Fatalf("unsent = %d rows, err=%v; want 1", len(rows), err)
	}

	changed, err := h.st.MarkOutboxSent(ctx, rows[0].ID, time.Now().UnixMilli(), 1)
	if err != nil || !changed {
		t.Fatalf("mark sent: changed=%v err=%v", changed, err)
	}
	// 再标一次返回 false:并发的另一个 relay 实例不会覆盖时间戳。
	if changed, err := h.st.MarkOutboxSent(ctx, rows[0].ID, time.Now().UnixMilli(), 1); err != nil || changed {
		t.Fatalf("second mark: changed=%v err=%v, want false/nil", changed, err)
	}

	rows, err = h.st.LoadUnsentOutbox(ctx, 10)
	if err != nil || len(rows) != 0 {
		t.Fatalf("unsent after mark = %d rows, err=%v; want 0", len(rows), err)
	}
}

// prune 只删已投递且过了保留期的;未投递的一条都不能动。
func TestOutboxPrune(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	const g = "g:prune"

	if err := h.st.CreateConv(ctx, g, "", 1); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := h.st.AddMember(ctx, g, 1, 2); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := h.st.AddMember(ctx, g, 1, 3); err != nil {
		t.Fatalf("add: %v", err)
	}

	rows, err := h.st.LoadUnsentOutbox(ctx, 10)
	if err != nil || len(rows) != 2 {
		t.Fatalf("unsent = %d, err=%v", len(rows), err)
	}
	// 只标第一条。
	if _, err := h.st.MarkOutboxSent(ctx, rows[0].ID, time.Now().UnixMilli(), 1); err != nil {
		t.Fatalf("mark: %v", err)
	}

	// 用一个未来的时间点 prune:已投递的被删,未投递的留着。
	// 死信保留期用同一个未来时间点,当前没有死信行,不影响结果。
	n, err := h.st.PruneOutbox(ctx, time.Now().Add(time.Hour).UnixMilli(), time.Now().Add(time.Hour).UnixMilli())
	if err != nil {
		t.Fatalf("prune: %v", err)
	}
	if n != 1 {
		t.Fatalf("pruned %d rows, want 1", n)
	}
	left, err := h.st.LoadUnsentOutbox(ctx, 10)
	if err != nil || len(left) != 1 || left[0].ID != rows[1].ID {
		t.Fatalf("unsent after prune = %+v, err=%v", left, err)
	}
}
