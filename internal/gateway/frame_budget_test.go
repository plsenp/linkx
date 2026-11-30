package gateway

import (
	"context"
	"fmt"
	"testing"

	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/gatewaytest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// budgetReads 返回可配置长度的会话列表,用于帧预算测试。
type budgetReads struct {
	dialogs []*readv1.Dialog
}

func (f *budgetReads) MarkRead(context.Context, *readv1.MarkReadRequest) (*readv1.MarkReadResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetReads) GetReads(context.Context, *readv1.GetReadsRequest) (*readv1.GetReadsResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetReads) ListDialogs(context.Context, *readv1.ListDialogsRequest) (*readv1.ListDialogsResponse, error) {
	return &readv1.ListDialogsResponse{Dialogs: f.dialogs}, nil
}

// budgetConvs 返回可配置长度的成员列表,用于帧预算测试。
type budgetConvs struct {
	members []*convv1.ConvMember
	info    *convv1.ConvInfo
}

func (f *budgetConvs) CreateConv(context.Context, *convv1.CreateConvRequest) (*convv1.CreateConvResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetConvs) AddMember(context.Context, *convv1.AddMemberRequest) (*convv1.AddMemberResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetConvs) RemoveMember(context.Context, *convv1.RemoveMemberRequest) (*convv1.RemoveMemberResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetConvs) DissolveConv(context.Context, *convv1.DissolveConvRequest) (*convv1.DissolveConvResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetConvs) TransferOwner(context.Context, *convv1.TransferOwnerRequest) (*convv1.TransferOwnerResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetConvs) UpdateConvInfo(context.Context, *convv1.UpdateConvInfoRequest) (*convv1.UpdateConvInfoResponse, error) {
	return nil, status.Error(codes.Unimplemented, "")
}

func (f *budgetConvs) ListMembers(context.Context, *convv1.ListMembersRequest) (*convv1.ListMembersResponse, error) {
	return &convv1.ListMembersResponse{Members: f.members, Info: f.info}, nil
}

func askDialogs(t *testing.T, p *gatewaytest.Peer, after string) *gatewayv1.DialogsResult {
	t.Helper()
	var payload []byte
	if after != "" {
		payload = mustEncode(t, &gatewayv1.DialogsRequest{AfterConv: after})
	}
	if err := p.Send(&gwx.Frame{Cmd: CmdDialogs, Seq: 2, Payload: payload}); err != nil {
		t.Fatalf("send dialogs: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdDialogsResult {
		t.Fatalf("dialogs reply = cmd %d, want CmdDialogsResult (payload %q)", f.Cmd, f.Payload)
	}
	var res gatewayv1.DialogsResult
	if err := proto.Unmarshal(f.Payload, &res); err != nil {
		t.Fatalf("decode DialogsResult: %v", err)
	}
	return &res
}

func askMembers(t *testing.T, p *gatewaytest.Peer, conv string, afterUID int64) *gatewayv1.ConvMembersResult {
	t.Helper()
	if err := p.Send(&gwx.Frame{
		Cmd: CmdConvMembers, Seq: 3,
		Payload: mustEncode(t, &gatewayv1.ConvMembersRequest{Conv: conv, AfterUid: afterUID}),
	}); err != nil {
		t.Fatalf("send conv members: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdConvMembersResult {
		t.Fatalf("members reply = cmd %d, want CmdConvMembersResult (payload %q)", f.Cmd, f.Payload)
	}
	var res gatewayv1.ConvMembersResult
	if err := proto.Unmarshal(f.Payload, &res); err != nil {
		t.Fatalf("decode ConvMembersResult: %v", err)
	}
	return &res
}

// TestDialogsFrameBudget 验证会话列表按帧预算截断并给出可续拉的游标:
// 超 64KB 时旧行为是编码失败被吞,客户端永远收不到;修复后第一页必须
// 合法、has_more=true、next_conv 指向最后一页条目。
func TestDialogsFrameBudget(t *testing.T) {
	rd := &budgetReads{}
	for i := 0; i < 100; i++ {
		rd.dialogs = append(rd.dialogs, &readv1.Dialog{
			Conv:        fmt.Sprintf("g:%04d", i),
			LastSeq:     int64(i + 1),
			LastReadSeq: int64(i),
			Unread:      1,
			Name:        "group-name-padding",
		})
	}
	cfg := testConfig()
	cfg.Reads = rd
	cfg.MaxPayload = 2048 // 小预算,几十条就会截断
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.2.0.1:1000")
	auth(t, p, "tk-1", "ios")

	first := askDialogs(t, p, "")
	if len(first.GetDialogs()) == 0 || len(first.GetDialogs()) >= len(rd.dialogs) {
		t.Fatalf("first page has %d dialogs, want 0 < n < 100", len(first.GetDialogs()))
	}
	if !first.GetHasMore() {
		t.Fatal("first page must report has_more")
	}
	last := first.GetDialogs()[len(first.GetDialogs())-1].GetConv()
	if first.GetNextConv() != last {
		t.Fatalf("next_conv = %q, want last entry %q", first.GetNextConv(), last)
	}

	second := askDialogs(t, p, first.GetNextConv())
	if len(second.GetDialogs()) == 0 {
		t.Fatal("second page must not be empty")
	}
	if second.GetDialogs()[0].GetConv() <= last {
		t.Fatalf("second page starts at %q, must be after cursor %q", second.GetDialogs()[0].GetConv(), last)
	}
}

// TestConvMembersFrameBudget 验证成员列表的分页截断:万人群远超 64KB,
// 第一页必须合法返回并带 next_uid,第二页从 after_uid 之后继续。
func TestConvMembersFrameBudget(t *testing.T) {
	cv := &budgetConvs{info: &convv1.ConvInfo{ConvId: "g:1", Name: "big"}}
	for i := int64(1); i <= 100; i++ {
		cv.members = append(cv.members, &convv1.ConvMember{Uid: i, State: 1})
	}
	cfg := testConfig()
	cfg.Convs = cv
	cfg.MaxPayload = 2048
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.2.0.2:1000")
	auth(t, p, "tk-1", "ios")

	first := askMembers(t, p, "g:1", 0)
	if len(first.GetMembers()) == 0 || len(first.GetMembers()) >= 100 {
		t.Fatalf("first page has %d members, want 0 < n < 100", len(first.GetMembers()))
	}
	if !first.GetHasMore() {
		t.Fatal("first page must report has_more")
	}
	lastUID := first.GetMembers()[len(first.GetMembers())-1].GetUid()
	if first.GetNextUid() != lastUID {
		t.Fatalf("next_uid = %d, want last entry %d", first.GetNextUid(), lastUID)
	}

	second := askMembers(t, p, "g:1", first.GetNextUid())
	if len(second.GetMembers()) == 0 {
		t.Fatal("second page must not be empty")
	}
	if second.GetMembers()[0].GetUid() <= lastUID {
		t.Fatalf("second page starts at uid %d, must be after cursor %d", second.GetMembers()[0].GetUid(), lastUID)
	}
}

// TestDialogsEmptyPayloadIsFirstPage 验证旧客户端(空 payload)不被当成坏请求。
func TestDialogsEmptyPayloadIsFirstPage(t *testing.T) {
	rd := &budgetReads{dialogs: []*readv1.Dialog{{Conv: "g:1"}}}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.2.0.3:1000")
	auth(t, p, "tk-1", "ios")

	res := askDialogs(t, p, "")
	if len(res.GetDialogs()) != 1 || res.GetDialogs()[0].GetConv() != "g:1" {
		t.Fatalf("dialogs = %v, want [g:1]", res.GetDialogs())
	}
}
