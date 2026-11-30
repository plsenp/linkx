package read

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

type fakeStore struct {
	markCalls [][3]any // conv, uid, seq
	marks     map[[2]any]State
	dialogs   []Dialog
	getUids   []int64
	markErr   error
	getErr    error
	listErr   error

	// 最近一次 ListDialogs 的分页参数,供断言透传。
	listAfter string
	listLimit int32
}

func (f *fakeStore) MarkRead(_ context.Context, conv string, uid int64, seq int64) (State, error) {
	f.markCalls = append(f.markCalls, [3]any{conv, uid, seq})
	if f.markErr != nil {
		return State{}, f.markErr
	}
	if f.marks != nil {
		if st, ok := f.marks[[2]any{conv, uid}]; ok {
			return st, nil
		}
	}
	return State{Conv: conv, UID: uid, LastSeq: seq}, nil
}

func (f *fakeStore) GetReads(_ context.Context, _ string, uids []int64) ([]State, error) {
	f.getUids = append([]int64(nil), uids...)
	if f.getErr != nil {
		return nil, f.getErr
	}
	return nil, nil
}

func (f *fakeStore) ListDialogs(_ context.Context, _ int64, afterConv string, limit int32) ([]Dialog, error) {
	f.listAfter = afterConv
	f.listLimit = limit
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.dialogs, nil
}

// accessAll 放行所有会话。单条用例要验证"不在会话里"时用 accessNone。
type accessAll struct{}

func (accessAll) CanAccess(context.Context, string, int64) (bool, error) { return true, nil }

type accessNone struct{}

func (accessNone) CanAccess(context.Context, string, int64) (bool, error) { return false, nil }

type accessErr struct{}

func (accessErr) CanAccess(context.Context, string, int64) (bool, error) {
	return false, io.ErrUnexpectedEOF
}

func newSvc(st Reader, ac Access) *Service {
	s, err := New(Config{
		Store:  st,
		Access: ac,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		panic(err)
	}
	return s
}

func markReq(uid int64, conv string, seq int64) *readv1.MarkReadRequest {
	return &readv1.MarkReadRequest{Uid: uid, Conv: conv, Seq: seq}
}

// 不在会话里就报不了已读。没有这条,任何人持令牌就能清掉别人的红点。
func TestMarkReadRequiresMembership(t *testing.T) {
	st := &fakeStore{}
	s := newSvc(st, accessNone{})

	_, err := s.MarkRead(context.Background(), markReq(1001, "g:42", 10))
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
	if len(st.markCalls) != 0 {
		t.Fatalf("store 不该被调用: %+v", st.markCalls)
	}
}

// 权限查询本身故障是可重试的,不能被翻成"你没权限" —— 那会让一次
// 数据库抖动变成一次用户投诉。
func TestMarkReadAccessErrorIsUnavailable(t *testing.T) {
	s := newSvc(&fakeStore{}, accessErr{})
	_, err := s.MarkRead(context.Background(), markReq(1001, "g:42", 10))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable", status.Code(err))
	}
}

func TestMarkReadValidates(t *testing.T) {
	s := newSvc(&fakeStore{}, accessAll{})
	for _, req := range []*readv1.MarkReadRequest{
		{Uid: 0, Conv: "g:1", Seq: 1},
		{Uid: 1001, Conv: "", Seq: 1},
		{Uid: 1001, Conv: "g:1", Seq: -1},
	} {
		if _, err := s.MarkRead(context.Background(), req); status.Code(err) != codes.InvalidArgument {
			t.Errorf("%+v: code = %v, want InvalidArgument", req, status.Code(err))
		}
	}
}

// 空 uids 表示查自己。这是"换设备后同步已读位置"最常见的用法,
// 不该要求客户端把自己的 uid 再填一遍。
func TestGetReadsEmptyMeansSelf(t *testing.T) {
	st := &fakeStore{}
	s := newSvc(st, accessAll{})

	if _, err := s.GetReads(context.Background(), &readv1.GetReadsRequest{
		Uid: 1001, Conv: "g:1",
	}); err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(st.getUids) != 1 || st.getUids[0] != 1001 {
		t.Fatalf("uids = %v, want [1001]", st.getUids)
	}
}

// 超过上限截断而不是报错:客户端多传了几个不该让整次查询失败。
// 但也不能静默 —— 服务端留一条 warn(这里只验行为)。
func TestGetReadsTruncates(t *testing.T) {
	st := &fakeStore{}
	s := newSvc(st, accessAll{})

	uids := make([]int64, MaxQueryUIDs+50)
	for i := range uids {
		uids[i] = int64(i + 1)
	}
	if _, err := s.GetReads(context.Background(), &readv1.GetReadsRequest{
		Uid: 1001, Conv: "g:1", Uids: uids,
	}); err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(st.getUids) != MaxQueryUIDs {
		t.Fatalf("uids 长度 = %d, want %d", len(st.getUids), MaxQueryUIDs)
	}
}

// 查别人的已读也要先证明自己在会话里 —— 不加的话,任何持令牌的调用方
// 都能枚举任意会话的成员活跃度。
func TestGetReadsRequiresMembership(t *testing.T) {
	s := newSvc(&fakeStore{}, accessNone{})
	_, err := s.GetReads(context.Background(), &readv1.GetReadsRequest{
		Uid: 1001, Conv: "g:42", Uids: []int64{1001, 1002},
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
}

func TestListDialogsPassesThrough(t *testing.T) {
	st := &fakeStore{dialogs: []Dialog{
		{Conv: "g:1", Name: "研发一组", Avatar: "a.png", MemberCount: 3, OwnerUID: 1002,
			LastSeq: 50, LastReadSeq: 20, Unread: 30},
		{Conv: "g:2", LastSeq: 10, LastReadSeq: 10, Unread: 0},
	}}
	s := newSvc(st, accessAll{})

	resp, err := s.ListDialogs(context.Background(), &readv1.ListDialogsRequest{Uid: 1001})
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(resp.GetDialogs()) != 2 {
		t.Fatalf("got %d dialogs", len(resp.GetDialogs()))
	}
	d := resp.GetDialogs()[0]
	if d.GetConv() != "g:1" || d.GetUnread() != 30 || d.GetLastReadSeq() != 20 {
		t.Fatalf("dialog = %+v", d)
	}
	// 群资料是这次新增的字段,透传错了客户端会话列表就只显示 conv_id。
	if d.GetName() != "研发一组" || d.GetAvatar() != "a.png" ||
		d.GetMemberCount() != 3 || d.GetOwnerUid() != 1002 {
		t.Fatalf("dialog profile = %+v", d)
	}
}

// TestListDialogsPagination 验证分页参数透传与归一:
//   - after_conv 原样传给存储层(SQL 用它做 keyset 分页);
//   - limit=0 → 默认 500,超上限 → clamp 到 1000(不设上限时一次能拉回
//     几千个会话,单次响应会撞上 gRPC 的 4MB 上限)。
func TestListDialogsPagination(t *testing.T) {
	st := &fakeStore{}
	s := newSvc(st, accessAll{})

	if _, err := s.ListDialogs(context.Background(),
		&readv1.ListDialogsRequest{Uid: 1001, AfterConv: "g:9"}); err != nil {
		t.Fatalf("list: %v", err)
	}
	if st.listAfter != "g:9" || st.listLimit != 500 {
		t.Fatalf("after=%q limit=%d, want g:9 / 500", st.listAfter, st.listLimit)
	}

	if _, err := s.ListDialogs(context.Background(),
		&readv1.ListDialogsRequest{Uid: 1001, Limit: 5000}); err != nil {
		t.Fatalf("list: %v", err)
	}
	if st.listLimit != 1000 {
		t.Fatalf("limit = %d, want clamp to 1000", st.listLimit)
	}
}

func TestListDialogsValidates(t *testing.T) {
	s := newSvc(&fakeStore{}, accessAll{})
	if _, err := s.ListDialogs(context.Background(), &readv1.ListDialogsRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument", status.Code(err))
	}
}
