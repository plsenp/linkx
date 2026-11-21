package history

// 冷读路径的单元测试:older 三态、FORWARD 的缺口、导出 RPC 的错误映射。
// 存储层的行为由 archive 包的集成测试覆盖,这里验的是「HistoryService 怎么
// 解释存储层给的答案」。

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/archive"
	"github.com/plsenp/linkx/internal/seqmsg"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

// ---------- fakes ----------

type fakeCold struct {
	state archive.OlderState
	err   error
	calls int
}

func (f *fakeCold) Older(context.Context, string, int64) (archive.OlderState, error) {
	f.calls++
	return f.state, f.err
}

type fakeExports struct {
	createFN  func(archive.CreateRequest) (archive.Task, error)
	getFN     func(string, int64) (archive.Task, error)
	refreshFN func(string, int64) (archive.Task, error)
	lastReq   archive.CreateRequest
}

func (f *fakeExports) Create(_ context.Context, req archive.CreateRequest) (archive.Task, error) {
	f.lastReq = req
	if f.createFN != nil {
		return f.createFN(req)
	}
	return archive.Task{ID: "t1", ConvID: req.ConvID, UID: req.UID, Status: archive.StatusPending}, nil
}

func (f *fakeExports) Get(_ context.Context, id string, uid int64) (archive.Task, error) {
	if f.getFN != nil {
		return f.getFN(id, uid)
	}
	return archive.Task{ID: id, UID: uid, Status: archive.StatusReady, ObjectKey: "k", Token: "tok"}, nil
}

func (f *fakeExports) RefreshToken(_ context.Context, id string, uid int64) (archive.Task, error) {
	if f.refreshFN != nil {
		return f.refreshFN(id, uid)
	}
	return archive.Task{ID: id, UID: uid, Status: archive.StatusReady, ObjectKey: "k", Token: "tok2"}, nil
}

func newColdService(t *testing.T, ex Exports) (*Service, *fakeCold) {
	t.Helper()
	cold := &fakeCold{state: archive.OlderArchived}
	s, err := New(Config{
		Loader:  &fakeLoader{data: map[string][]seqmsg.Message{}},
		Access:  &fakeAccess{allow: true},
		Exports: ex,
		Cold:    cold,
		Logger:  testLogger(),
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	return s, cold
}

// ---------- older ----------

// 热表取满了就不该去打冷表:这一页还没翻完,冷区的事轮不到现在问。
func TestOlderSkippedWhenHasMore(t *testing.T) {
	loader := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(5)}}
	cold := &fakeCold{state: archive.OlderArchived}
	s, _ := New(Config{Loader: loader, Access: &fakeAccess{allow: true}, Cold: cold, Logger: testLogger()})

	resp := list(t, s, &historyv1.ListRequest{Uid: 1, Conv: "g:1", Limit: 2})
	if !resp.GetHasMore() {
		t.Fatal("应当还有更多")
	}
	if cold.calls != 0 {
		t.Fatalf("has_more=true 时不该查冷区,实际查了 %d 次", cold.calls)
	}
	if resp.GetOlder() != historyv1.OlderState_OLDER_STATE_UNSPECIFIED {
		t.Fatalf("older = %v", resp.GetOlder())
	}
}

func TestOlderStates(t *testing.T) {
	cases := []struct {
		name string
		in   archive.OlderState
		want historyv1.OlderState
	}{
		{"archived", archive.OlderArchived, historyv1.OlderState_OLDER_STATE_ARCHIVED},
		{"expired", archive.OlderExpired, historyv1.OlderState_OLDER_STATE_EXPIRED},
		{"none", archive.OlderNone, historyv1.OlderState_OLDER_STATE_UNSPECIFIED},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			loader := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(2)}}
			cold := &fakeCold{state: tc.in}
			s, _ := New(Config{Loader: loader, Access: &fakeAccess{allow: true}, Cold: cold, Logger: testLogger()})

			resp := list(t, s, &historyv1.ListRequest{Uid: 1, Conv: "g:1", Limit: 50})
			if resp.GetHasMore() {
				t.Fatal("2 条消息 limit=50,不该有更多")
			}
			if resp.GetOlder() != tc.want {
				t.Fatalf("older = %v, want %v", resp.GetOlder(), tc.want)
			}
			if cold.calls != 1 {
				t.Fatalf("应当恰好查一次冷区,实际 %d", cold.calls)
			}
		})
	}
}

// 冷区判定失败时不能把 older 说成「没有」:那会让客户端停止翻页,
// 而更早的消息其实还在对象存储里。返回零值 + 打日志是唯一诚实的选择。
func TestOlderErrorKeepsResponse(t *testing.T) {
	loader := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(2)}}
	cold := &fakeCold{err: errors.New("pg down")}
	s, _ := New(Config{Loader: loader, Access: &fakeAccess{allow: true}, Cold: cold, Logger: testLogger()})

	resp := list(t, s, &historyv1.ListRequest{Uid: 1, Conv: "g:1", Limit: 50})
	if len(resp.GetMsgs()) != 2 {
		t.Fatalf("冷区查询失败不该影响本页结果,实际 %d 条", len(resp.GetMsgs()))
	}
	if resp.GetOlder() != historyv1.OlderState_OLDER_STATE_UNSPECIFIED {
		t.Fatalf("older = %v", resp.GetOlder())
	}
}

// FORWARD 的锚点落在冷区时,热表从自己的最早一条开始返回,中间那段是洞。
func TestGapInCold(t *testing.T) {
	// 热表只有 seq 101..103,客户端带着 after=10 回来。
	data := []seqmsg.Message{
		{Conv: "g:1", Seq: 101}, {Conv: "g:1", Seq: 102}, {Conv: "g:1", Seq: 103},
	}
	loader := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": data}}
	cold := &fakeCold{state: archive.OlderArchived}
	s, _ := New(Config{Loader: loader, Access: &fakeAccess{allow: true}, Cold: cold, Logger: testLogger()})

	resp := list(t, s, &historyv1.ListRequest{
		Uid: 1, Conv: "g:1", Direction: historyv1.Direction_DIRECTION_FORWARD, Seq: 10, Limit: 50,
	})
	if !resp.GetGapInCold() {
		t.Fatal("101 > 10+1 且冷区有货,应当置 gap_in_cold")
	}
	if resp.GetOlder() != historyv1.OlderState_OLDER_STATE_ARCHIVED {
		t.Fatalf("older = %v", resp.GetOlder())
	}
}

// 锚点连续(没有缺口)时不该误报。
func TestNoGapWhenContiguous(t *testing.T) {
	loader := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": seqRange(3)}}
	cold := &fakeCold{state: archive.OlderArchived}
	s, _ := New(Config{Loader: loader, Access: &fakeAccess{allow: true}, Cold: cold, Logger: testLogger()})

	resp := list(t, s, &historyv1.ListRequest{
		Uid: 1, Conv: "g:1", Direction: historyv1.Direction_DIRECTION_FORWARD, Seq: 0, Limit: 50,
	})
	if resp.GetGapInCold() {
		t.Fatal("从 0 开始拉,第一条是 1,没有缺口")
	}
}

// 缺口在热区(冷区没有)时,不能报 gap_in_cold —— 那个标记的意思是
// 「去建导出任务」,指向一个空的冷区等于让客户端白跑一趟。
func TestGapOnlyWhenArchived(t *testing.T) {
	data := []seqmsg.Message{{Conv: "g:1", Seq: 101}, {Conv: "g:1", Seq: 102}}
	loader := &fakeLoader{data: map[string][]seqmsg.Message{"g:1": data}}
	cold := &fakeCold{state: archive.OlderExpired}
	s, _ := New(Config{Loader: loader, Access: &fakeAccess{allow: true}, Cold: cold, Logger: testLogger()})

	resp := list(t, s, &historyv1.ListRequest{
		Uid: 1, Conv: "g:1", Direction: historyv1.Direction_DIRECTION_FORWARD, Seq: 10, Limit: 50,
	})
	if resp.GetGapInCold() {
		t.Fatal("冷区是 expired 不是 archived,不该置 gap_in_cold")
	}
	if resp.GetOlder() != historyv1.OlderState_OLDER_STATE_EXPIRED {
		t.Fatalf("older = %v", resp.GetOlder())
	}
}

// ---------- 导出 RPC ----------

func TestCreateExportMapsRequest(t *testing.T) {
	ex := &fakeExports{}
	s, _ := newColdService(t, ex)

	_, err := s.CreateExport(context.Background(), &historyv1.CreateExportRequest{
		Uid: 1001, Conv: "g:1", Direction: historyv1.Direction_DIRECTION_FORWARD, Seq: 42, Limit: 200,
	})
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if ex.lastReq.Direction != archive.DirForward || ex.lastReq.AnchorSeq != 42 || ex.lastReq.MaxMsgs != 200 {
		t.Fatalf("参数没透传: %+v", ex.lastReq)
	}
	if ex.lastReq.UID != 1001 || ex.lastReq.ConvID != "g:1" {
		t.Fatalf("身份没透传: %+v", ex.lastReq)
	}
}

func TestCreateExportDenied(t *testing.T) {
	s, err := New(Config{
		Loader:  &fakeLoader{data: map[string][]seqmsg.Message{}},
		Access:  &fakeAccess{allow: false},
		Exports: &fakeExports{},
		Logger:  testLogger(),
	})
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	_, err = s.CreateExport(context.Background(), &historyv1.CreateExportRequest{Uid: 1, Conv: "g:1"})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v", status.Code(err))
	}
}

func TestExportUnimplementedWithoutStore(t *testing.T) {
	s, _ := New(Config{Loader: &fakeLoader{}, Access: &fakeAccess{allow: true}, Logger: testLogger()})
	if _, err := s.CreateExport(context.Background(), &historyv1.CreateExportRequest{Uid: 1, Conv: "g:1"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("CreateExport code = %v", status.Code(err))
	}
	if _, err := s.GetExport(context.Background(), &historyv1.GetExportRequest{Uid: 1, TaskId: "x"}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("GetExport code = %v", status.Code(err))
	}
}

func TestGetExportNotFound(t *testing.T) {
	ex := &fakeExports{getFN: func(string, int64) (archive.Task, error) {
		return archive.Task{}, archive.ErrTaskNotFound
	}}
	s, _ := newColdService(t, ex)
	_, err := s.GetExport(context.Background(), &historyv1.GetExportRequest{Uid: 1, TaskId: "nope"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("code = %v", status.Code(err))
	}
}

// 别人的任务与不存在的任务返回同一个码:分开报错等于确认 task_id 存在。
func TestGetExportForbiddenIsNotFound(t *testing.T) {
	ex := &fakeExports{getFN: func(string, int64) (archive.Task, error) {
		return archive.Task{}, archive.ErrTaskForbidden
	}}
	s, _ := newColdService(t, ex)
	_, err := s.GetExport(context.Background(), &historyv1.GetExportRequest{Uid: 1, TaskId: "other"})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v", status.Code(err))
	}
}

// 有对象才给下载地址:空结果的任务(冷区已经没有了)不该让客户端去下载
// 一个不存在的文件。
func TestTaskWithoutObjectHasNoDownloadPath(t *testing.T) {
	ex := &fakeExports{getFN: func(id string, uid int64) (archive.Task, error) {
		return archive.Task{ID: id, UID: uid, Status: archive.StatusReady, Rows: 0}, nil
	}}
	s, _ := newColdService(t, ex)
	resp, err := s.GetExport(context.Background(), &historyv1.GetExportRequest{Uid: 1, TaskId: "t"})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if resp.GetTask().GetDownloadPath() != "" {
		t.Fatalf("没有对象却给了下载地址: %q", resp.GetTask().GetDownloadPath())
	}
}

// 会话的所有消息都归档了,热表一条不剩。此时 BACKWARD 返回空页,
// 但 older 必须还是 ARCHIVED —— 否则客户端拿到「空 + 到底了」,
// 再也没机会发现历史还在对象存储里。
func TestOlderOnEmptyHotTable(t *testing.T) {
	loader := &fakeLoader{data: map[string][]seqmsg.Message{}}
	cold := &fakeCold{state: archive.OlderArchived}
	s, _ := New(Config{Loader: loader, Access: &fakeAccess{allow: true}, Cold: cold, Logger: testLogger()})

	resp := list(t, s, &historyv1.ListRequest{Uid: 1, Conv: "g:1", Limit: 50})
	if len(resp.GetMsgs()) != 0 {
		t.Fatalf("期望空页,得到 %d 条", len(resp.GetMsgs()))
	}
	if resp.GetOlder() != historyv1.OlderState_OLDER_STATE_ARCHIVED {
		t.Fatalf("空页时 older = %v, want ARCHIVED", resp.GetOlder())
	}
	if cold.calls != 1 {
		t.Fatalf("空页也应当查一次冷区,实际 %d", cold.calls)
	}
}
