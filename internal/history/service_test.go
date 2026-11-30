package history

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/seqmsg"

	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

// ---------- fakes ----------

// fakeLoader 在内存里模拟真实查询的语义:LoadRange 返倒序、LoadAfter 返升序。
// 两边的排序方向是接口契约的一部分,用假数据糊过去会把契约测丢。
type fakeLoader struct {
	data map[string][]seqmsg.Message // 每个会话按 seq 升序
	err  error
}

func (f *fakeLoader) LoadRange(_ context.Context, conv string, before int64, limit int32) ([]seqmsg.Message, error) {
	if f.err != nil {
		return nil, f.err
	}
	all := f.data[conv]
	out := make([]seqmsg.Message, 0, limit)
	for i := len(all) - 1; i >= 0 && int32(len(out)) < limit; i-- {
		if all[i].Seq < before {
			out = append(out, all[i])
		}
	}
	return out, nil
}

func (f *fakeLoader) LoadAfter(_ context.Context, conv string, after int64, limit int32) ([]seqmsg.Message, error) {
	if f.err != nil {
		return nil, f.err
	}
	out := make([]seqmsg.Message, 0, limit)
	for _, m := range f.data[conv] {
		if m.Seq > after {
			out = append(out, m)
			if int32(len(out)) >= limit {
				break
			}
		}
	}
	return out, nil
}

type fakeAccess struct {
	allow bool
	err   error
	calls int
}

func (f *fakeAccess) CanAccess(_ context.Context, _ string, _ int64) (bool, error) {
	f.calls++
	return f.allow, f.err
}

// ---------- helpers ----------

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// seqRange 造 1..n 的消息,按 seq 升序。
func seqRange(n int) []seqmsg.Message {
	out := make([]seqmsg.Message, n)
	for i := range out {
		out[i] = seqmsg.Message{
			Conv: "g:1", Seq: int64(i + 1),
			Sender: int64(1000 + i), Body: []byte("m"), Ts: int64(i + 1),
		}
	}
	return out
}

func newService(t *testing.T, l Loader, a Access, limit int32) *Service {
	t.Helper()
	s, err := New(Config{Loader: l, Access: a, Limit: limit, Logger: testLogger()})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	return s
}

func list(t *testing.T, s *Service, req *historyv1.ListRequest) *historyv1.ListResponse {
	t.Helper()
	resp, err := s.List(context.Background(), req)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	return resp
}

func seqs(msgs []*historyv1.Message) []int64 {
	out := make([]int64, len(msgs))
	for i, m := range msgs {
		out[i] = m.Seq
	}
	return out
}

// ---------- tests ----------

// TestListBackwardFromLatest 打开会话时的默认动作:取最新的 N 条,升序返回。
func TestListBackwardFromLatest(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(10)}}
	s := newService(t, l, &fakeAccess{allow: true}, 3)

	// seq=0 表示从最新开始(内部换成 MaxInt64)。
	resp := list(t, s, &historyv1.ListRequest{Uid: 7, Conv: "g:1", Limit: 3})
	if got := seqs(resp.GetMsgs()); len(got) != 3 || got[0] != 8 || got[2] != 10 {
		t.Fatalf("seqs = %v, want [8 9 10] in ascending order", got)
	}
	if !resp.GetHasMore() {
		t.Fatal("has_more = false, want true")
	}
}

func TestListBackwardWithAnchor(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(10)}}
	s := newService(t, l, &fakeAccess{allow: true}, 3)

	// 锚点不包含在结果里:seq < 8 取 [7 6 5],升序后 [5 6 7]。
	resp := list(t, s, &historyv1.ListRequest{
		Uid: 7, Conv: "g:1", Seq: 8, Limit: 3,
		Direction: historyv1.Direction_DIRECTION_BACKWARD,
	})
	if got := seqs(resp.GetMsgs()); len(got) != 3 || got[0] != 5 || got[2] != 7 {
		t.Fatalf("seqs = %v, want [5 6 7]", got)
	}
	if !resp.GetHasMore() {
		t.Fatal("has_more = false, want true")
	}
}

// TestListBackwardReachesBeginning 翻到头时 has_more 必须是 false,否则客户端
// 会一直发一个永远返回空页的请求。
func TestListBackwardReachesBeginning(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(3)}}
	s := newService(t, l, &fakeAccess{allow: true}, 10)

	resp := list(t, s, &historyv1.ListRequest{Uid: 7, Conv: "g:1", Limit: 10})
	if got := seqs(resp.GetMsgs()); len(got) != 3 || got[0] != 1 || got[2] != 3 {
		t.Fatalf("seqs = %v, want [1 2 3]", got)
	}
	if resp.GetHasMore() {
		t.Fatal("has_more = true at the beginning, want false")
	}
}

// TestListForwardFillsGap 断线重连:客户端带着最大 seq 回来,只要之后的部分。
func TestListForwardFillsGap(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(10)}}
	s := newService(t, l, &fakeAccess{allow: true}, 100)

	resp := list(t, s, &historyv1.ListRequest{
		Uid: 7, Conv: "g:1", Seq: 6,
		Direction: historyv1.Direction_DIRECTION_FORWARD,
	})
	if got := seqs(resp.GetMsgs()); len(got) != 4 || got[0] != 7 || got[3] != 10 {
		t.Fatalf("seqs = %v, want [7 8 9 10]", got)
	}
	if resp.GetHasMore() {
		t.Fatal("has_more = true, want false")
	}
}

// TestListForwardHasMore 缺口比一页大时,客户端要继续往后翻。
func TestListForwardHasMore(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(10)}}
	s := newService(t, l, &fakeAccess{allow: true}, 2)

	resp := list(t, s, &historyv1.ListRequest{
		Uid: 7, Conv: "g:1", Seq: 0, Limit: 2,
		Direction: historyv1.Direction_DIRECTION_FORWARD,
	})
	// seq=0 的 forward 从最旧开始。
	if got := seqs(resp.GetMsgs()); len(got) != 2 || got[0] != 1 || got[1] != 2 {
		t.Fatalf("seqs = %v, want [1 2]", got)
	}
	if !resp.GetHasMore() {
		t.Fatal("has_more = false, want true")
	}
}

// TestListTruncatesLimit 单次请求超过上限时按上限截断,而不是让它撞 gRPC 的
// 消息上限 —— 那个失败在两边都看不出原因。
func TestListTruncatesLimit(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(MaxLimit * 2)}}
	s := newService(t, l, &fakeAccess{allow: true}, 0)

	resp := list(t, s, &historyv1.ListRequest{Uid: 7, Conv: "g:1", Limit: 100_000})
	if n := len(resp.GetMsgs()); n != MaxLimit {
		t.Fatalf("returned %d msgs, want the cap %d", n, MaxLimit)
	}
	if !resp.GetHasMore() {
		t.Fatal("has_more = false, want true")
	}
}

func TestListUsesDefaultLimit(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(DefaultLimit + 10)}}
	s := newService(t, l, &fakeAccess{allow: true}, 0)

	resp := list(t, s, &historyv1.ListRequest{Uid: 7, Conv: "g:1"})
	if n := len(resp.GetMsgs()); n != DefaultLimit {
		t.Fatalf("returned %d msgs, want the default %d", n, DefaultLimit)
	}
}

// TestListUnspecifiedDirectionIsBackward 没填方向时取最近的,不是最旧的。
func TestListUnspecifiedDirectionIsBackward(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(10)}}
	s := newService(t, l, &fakeAccess{allow: true}, 2)

	resp := list(t, s, &historyv1.ListRequest{Uid: 7, Conv: "g:1", Limit: 2})
	if got := seqs(resp.GetMsgs()); len(got) != 2 || got[1] != 10 {
		t.Fatalf("seqs = %v, want the latest two [9 10]", got)
	}
}

func TestListEmptyConversation(t *testing.T) {
	l := &fakeLoader{}
	s := newService(t, l, &fakeAccess{allow: true}, 10)

	resp := list(t, s, &historyv1.ListRequest{Uid: 7, Conv: "g:empty"})
	if len(resp.GetMsgs()) != 0 || resp.GetHasMore() {
		t.Fatalf("resp = %+v, want empty and no more", resp)
	}
}

func TestListRejectsNonMember(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(3)}}
	s := newService(t, l, &fakeAccess{allow: false}, 10)

	_, err := s.List(context.Background(), &historyv1.ListRequest{Uid: 7, Conv: "g:1"})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("err = %v, want PermissionDenied", err)
	}
}

func TestListRejectsMissingIdentity(t *testing.T) {
	s := newService(t, &fakeLoader{}, &fakeAccess{allow: true}, 10)

	_, err := s.List(context.Background(), &historyv1.ListRequest{Conv: "g:1"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("err = %v, want Unauthenticated", err)
	}
	_, err = s.List(context.Background(), &historyv1.ListRequest{Uid: 7})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("err = %v, want InvalidArgument", err)
	}
}

// TestListAccessErrorIsInternal 权限检查本身失败时不能当成「拒绝」:
// 那会让一次 PG 抖动变成「你被踢出群了」。
func TestListAccessErrorIsInternal(t *testing.T) {
	s := newService(t, &fakeLoader{}, &fakeAccess{err: errors.New("pg down")}, 10)

	_, err := s.List(context.Background(), &historyv1.ListRequest{Uid: 7, Conv: "g:1"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want Internal", err)
	}
}

func TestListLoadErrorIsInternal(t *testing.T) {
	s := newService(t, &fakeLoader{err: errors.New("pg down")}, &fakeAccess{allow: true}, 10)

	_, err := s.List(context.Background(), &historyv1.ListRequest{Uid: 7, Conv: "g:1"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("err = %v, want Internal", err)
	}
}

// TestListCarriesEveryField 字段漏一个客户端就渲染不出来,而这类错在编译期
// 完全看不出来。
func TestListCarriesEveryField(t *testing.T) {
	l := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": {{
		Conv: "g:1", Seq: 9, Sender: 1001, Kind: "conv_event",
		Body: []byte("payload"), Ts: 1_700_000_000_123, RawOffset: 42,
	}}}}
	s := newService(t, l, &fakeAccess{allow: true}, 10)

	resp := list(t, s, &historyv1.ListRequest{Uid: 1001, Conv: "g:1"})
	if len(resp.GetMsgs()) != 1 {
		t.Fatalf("msgs = %d, want 1", len(resp.GetMsgs()))
	}
	m := resp.GetMsgs()[0]
	if m.GetSeq() != 9 || m.GetSender() != 1001 || m.GetKind() != "conv_event" ||
		string(m.GetBody()) != "payload" || m.GetTs() != 1_700_000_000_123 {
		t.Fatalf("msg = %+v", m)
	}
}

func TestNewRejectsMissingDeps(t *testing.T) {
	if _, err := New(Config{Access: &fakeAccess{}}); err == nil {
		t.Fatal("want error for nil Loader")
	}
	if _, err := New(Config{Loader: &fakeLoader{}}); err == nil {
		t.Fatal("want error for nil Access")
	}
}

// TestListCapsPageByBytes 验证 RD-02:条数没超上限但正文超字节预算时
// 提前截断,并置 has_more —— 否则 200 × 64KB ≈ 12.5MiB 的响应会撞上
// gRPC 默认 4MiB 的接收上限(客户端报 ResourceExhausted)。
func TestListCapsPageByBytes(t *testing.T) {
	const bodySize = 300 << 10 // 每条 300KB:15 条就超过 4MiB 预算
	msgs := make([]seqmsg.Message, 0, 20)
	for i := int64(1); i <= 20; i++ {
		msgs = append(msgs, seqmsg.Message{
			Conv: "g:big", Seq: i, Sender: 1001,
			Body: make([]byte, bodySize), Ts: 1000 + i,
		})
	}
	loader := &fakeLoader{data: map[string][]seqmsg.Message{"g:big": msgs}}
	s := newService(t, loader, &fakeAccess{allow: true}, 50)

	resp, err := s.List(context.Background(), &historyv1.ListRequest{
		Uid: 1001, Conv: "g:big", Limit: 200,
	})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(resp.GetMsgs()) >= 20 {
		t.Fatalf("page = %d 条, want 字节预算截断后更少", len(resp.GetMsgs()))
	}
	if !resp.GetHasMore() {
		t.Fatal("has_more = false, 截断后必须为 true(否则客户端会以为到底了)")
	}
	// BACKWARD:保留最新一段,最后一条应是 seq 20。
	got := resp.GetMsgs()
	if last := got[len(got)-1]; last.GetSeq() != 20 {
		t.Fatalf("last seq = %d, want 20(BACKWARD 保留最新)", last.GetSeq())
	}
}

// TestCapPageBytesDirections 守截断方向:FORWARD 保留最早一段。
func TestCapPageBytesDirections(t *testing.T) {
	msgs := make([]seqmsg.Message, 0, 10)
	for i := int64(1); i <= 10; i++ {
		msgs = append(msgs, seqmsg.Message{Seq: i, Body: make([]byte, 100)})
	}
	kept, truncated := capPageBytes(msgs, 500, true) // 每条约 164B,只够 3 条
	if !truncated || len(kept) != 3 || kept[0].Seq != 1 || kept[2].Seq != 3 {
		t.Fatalf("forward kept=%d truncated=%v, want 3 条 seq 1..3", len(kept), truncated)
	}
	kept, truncated = capPageBytes(msgs, 500, false)
	if !truncated || len(kept) != 3 || kept[0].Seq != 8 || kept[2].Seq != 10 {
		t.Fatalf("backward kept=%d truncated=%v, want 3 条 seq 8..10", len(kept), truncated)
	}
}
