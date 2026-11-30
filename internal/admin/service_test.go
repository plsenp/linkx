package admin

import (
	"context"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/conv"
	adminv1 "github.com/plsenp/linkx/proto/linkx/admin/v1"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// fakeQueries 只记参数,按需返回。
type fakeQueries struct {
	msgs        []AdminMsg
	members     []AdminMember
	convs       []AdminConvBrief
	conv        AdminConv
	gotFilter   MsgFilter
	gotCursor   Cursor
	gotAsc      bool
	gotLimit    int
	errNotFound bool
}

func (f *fakeQueries) SearchMessages(_ context.Context, f2 MsgFilter, c Cursor, asc bool, limit int) ([]AdminMsg, error) {
	f.gotFilter, f.gotCursor, f.gotAsc, f.gotLimit = f2, c, asc, limit
	return f.msgs, nil
}
func (f *fakeQueries) ListMembers(_ context.Context, _ string) ([]AdminMember, error) {
	return f.members, nil
}
func (f *fakeQueries) ListConvsOfUser(_ context.Context, _ int64) ([]AdminConvBrief, error) {
	return f.convs, nil
}
func (f *fakeQueries) GetConv(_ context.Context, _ string) (AdminConv, error) {
	if f.errNotFound {
		return AdminConv{}, ErrNotFound
	}
	return f.conv, nil
}

func TestSearchRejectsEmptyFilter(t *testing.T) {
	s := NewService(&fakeQueries{})
	_, err := s.SearchMessages(context.Background(), &adminv1.SearchMessagesRequest{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("空过滤 = %v, want InvalidArgument(fail-closed,全表扫描不是合理场景)", err)
	}
}

func TestSearchClampsLimitAndFetchesOneExtra(t *testing.T) {
	fq := &fakeQueries{msgs: []AdminMsg{
		{Conv: "c", Seq: 1, Ts: 10}, {Conv: "c", Seq: 2, Ts: 9}, {Conv: "c", Seq: 3, Ts: 8},
	}}
	s := NewService(fq)
	resp, err := s.SearchMessages(context.Background(),
		&adminv1.SearchMessagesRequest{Conv: "c", Limit: 5000})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if fq.gotLimit != MaxPage+1 {
		t.Fatalf("fetch limit = %d, want %d(单页上限 + 1 条判断翻页)", fq.gotLimit, MaxPage+1)
	}
	// 3 条 < 上限,没有下一页。
	if resp.GetNextCursor() != nil {
		t.Fatalf("cursor = %v, want nil", resp.GetNextCursor())
	}
}

func TestSearchCursorFromLastRow(t *testing.T) {
	fq := &fakeQueries{msgs: []AdminMsg{
		{Conv: "c", Seq: 7, Ts: 100}, {Conv: "c", Seq: 6, Ts: 99},
		{Conv: "c", Seq: 5, Ts: 98}, // 第 3 条:limit=2 时是「多取的那条」
	}}
	s := NewService(fq)
	resp, err := s.SearchMessages(context.Background(),
		&adminv1.SearchMessagesRequest{Conv: "c", Limit: 2})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	nc := resp.GetNextCursor()
	if nc == nil || nc.GetTs() != 99 || nc.GetSeq() != 6 || nc.GetConv() != "c" {
		t.Fatalf("cursor = %+v, want ts=99 seq=6(取第 limit 条,不是多取那条)", nc)
	}
	if len(resp.GetMsgs()) != 2 {
		t.Fatalf("msgs = %d, want 2", len(resp.GetMsgs()))
	}
}

func TestSearchPassesCursorAndDirection(t *testing.T) {
	fq := &fakeQueries{}
	s := NewService(fq)
	_, err := s.SearchMessages(context.Background(), &adminv1.SearchMessagesRequest{
		Sender:    1001,
		Ascending: true,
		Cursor:    &adminv1.SearchCursor{Ts: 42, Conv: "p:1:2", Seq: 9},
	})
	if err != nil {
		t.Fatalf("search: %v", err)
	}
	if fq.gotCursor.Ts != 42 || fq.gotCursor.Conv != "p:1:2" || fq.gotCursor.Seq != 9 {
		t.Fatalf("cursor 丢失: %+v", fq.gotCursor)
	}
	if !fq.gotAsc || fq.gotFilter.Sender != 1001 {
		t.Fatalf("参数没透传: asc=%v filter=%+v", fq.gotAsc, fq.gotFilter)
	}
}

func TestGetConvNotFound(t *testing.T) {
	s := NewService(&fakeQueries{errNotFound: true})
	_, err := s.GetConv(context.Background(), &adminv1.GetConvRequest{Conv: "x"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("不存在的会话 = %v, want NotFound(静默空值会让后台分不清两种情况)", err)
	}
}

func TestRoleMapping(t *testing.T) {
	cases := []struct {
		in   int16
		want convv1.ConvRole
	}{
		{conv.RoleOwner, convv1.ConvRole_CONV_ROLE_OWNER},
		{conv.RoleAdmin, convv1.ConvRole_CONV_ROLE_ADMIN},
		{conv.RoleMember, convv1.ConvRole_CONV_ROLE_MEMBER},
		{9, convv1.ConvRole_CONV_ROLE_UNSPECIFIED},
	}
	for _, c := range cases {
		if got := roleToProto(c.in); got != c.want {
			t.Fatalf("roleToProto(%d) = %v, want %v", c.in, got, c.want)
		}
	}
}

// ---- 拦截器 ----

func handlerOK(ctx context.Context, req any) (any, error) { return "ok", nil }

func TestInterceptorFailClosedWhenTokenEmpty(t *testing.T) {
	ic := TokenUnaryInterceptor("")
	// 调用方 token 也是空串:ConstantTimeCompare("","") == 1,如果没有
	// fail-closed 前置检查,「服务端没配密钥 + 调用方传空值」就能通过。
	// 这正是 fail-closed 要堵的洞 —— 任意非空值碰上空配置反而不通。
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(TokenKey, ""))
	_, err := ic(ctx, nil, &grpc.UnaryServerInfo{}, handlerOK)
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("未配置密钥 = %v, want Unauthenticated(宁可全拒也不裸奔)", err)
	}
}

func TestInterceptorRequiresToken(t *testing.T) {
	ic := TokenUnaryInterceptor("secret")
	if _, err := ic(context.Background(), nil, &grpc.UnaryServerInfo{}, handlerOK); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("无 metadata = %v, want Unauthenticated", err)
	}
	if _, err := ic(metadata.NewIncomingContext(context.Background(), metadata.MD{}),
		nil, &grpc.UnaryServerInfo{}, handlerOK); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("无 token 头 = %v, want Unauthenticated", err)
	}
	if _, err := ic(metadata.NewIncomingContext(context.Background(), metadata.Pairs(TokenKey, "wrong")),
		nil, &grpc.UnaryServerInfo{}, handlerOK); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("错密钥 = %v, want Unauthenticated", err)
	}
	v, err := ic(metadata.NewIncomingContext(context.Background(), metadata.Pairs(TokenKey, "secret")),
		nil, &grpc.UnaryServerInfo{}, handlerOK)
	if err != nil || v != "ok" {
		t.Fatalf("对密钥 = %v, %v; want ok", v, err)
	}
}

// TestSearchDefaultsTimeWindow 验证 AD-01 的性能护栏:sender-only /
// kind-only 查询(无 conv、无 ts 下界)自动补近 7 天窗口。
//
// conv_msg 只有 PK(conv_id,seq) 与 (ts,conv_id,seq) 索引,无边界的
// sender/kind 过滤会扫全部 64 个分区再排序;后台是低流量运营场景,
// 不值得为此给每条消息多维护两个索引,补时间窗让查询走 ts 索引。
func TestSearchDefaultsTimeWindow(t *testing.T) {
	fq := &fakeQueries{}
	s := NewService(fq)
	before := time.Now().Add(-7 * 24 * time.Hour).UnixMilli()

	if _, err := s.SearchMessages(context.Background(),
		&adminv1.SearchMessagesRequest{Sender: 1001}); err != nil {
		t.Fatalf("search: %v", err)
	}
	got := fq.gotFilter.TsFrom
	if got < before-60_000 || got > before+60_000 {
		t.Fatalf("ts_from = %d, want ~now-7d (%d)", got, before)
	}

	// 显式 ts_from 原样保留(只在没有下界时补)。
	if _, err := s.SearchMessages(context.Background(),
		&adminv1.SearchMessagesRequest{Sender: 1001, TsFrom: 12345}); err != nil {
		t.Fatalf("search: %v", err)
	}
	if fq.gotFilter.TsFrom != 12345 {
		t.Fatalf("ts_from = %d, want 12345", fq.gotFilter.TsFrom)
	}

	// conv 过滤走 HASH 分区裁剪,不需要时间窗。
	if _, err := s.SearchMessages(context.Background(),
		&adminv1.SearchMessagesRequest{Conv: "g:1"}); err != nil {
		t.Fatalf("search: %v", err)
	}
	if fq.gotFilter.TsFrom != 0 {
		t.Fatalf("conv filter must not set ts_from, got %d", fq.gotFilter.TsFrom)
	}
}
