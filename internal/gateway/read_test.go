package gateway

import (
	"context"
	"sync"
	"testing"

	"github.com/plsenp/gwx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

type fakeReads struct {
	mu       sync.Mutex
	marks    []*readv1.MarkReadRequest
	queries  []*readv1.GetReadsRequest
	dialogs  []*readv1.ListDialogsRequest
	markResp *readv1.MarkReadResponse
	err      error
}

func (f *fakeReads) MarkRead(_ context.Context, req *readv1.MarkReadRequest) (*readv1.MarkReadResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.marks = append(f.marks, req)
	if f.err != nil {
		return nil, f.err
	}
	if f.markResp != nil {
		return f.markResp, nil
	}
	return &readv1.MarkReadResponse{State: &readv1.ReadState{
		Conv: req.GetConv(), Uid: req.GetUid(), LastSeq: req.GetSeq(),
	}}, nil
}

func (f *fakeReads) GetReads(_ context.Context, req *readv1.GetReadsRequest) (*readv1.GetReadsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries = append(f.queries, req)
	if f.err != nil {
		return nil, f.err
	}
	return &readv1.GetReadsResponse{}, nil
}

func (f *fakeReads) ListDialogs(_ context.Context, req *readv1.ListDialogsRequest) (*readv1.ListDialogsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dialogs = append(f.dialogs, req)
	if f.err != nil {
		return nil, f.err
	}
	return &readv1.ListDialogsResponse{Dialogs: []*readv1.Dialog{
		{Conv: "g:1", LastSeq: 9, LastReadSeq: 4, Unread: 5},
	}}, nil
}

func (f *fakeReads) lastMark() *readv1.MarkReadRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.marks) == 0 {
		return nil
	}
	return f.marks[len(f.marks)-1]
}

// 已读的核心契约:uid 取自连接,不取自请求。否则任何人都能把别人的
// 红点清掉 —— 而未读数是"我的状态",被别人改是最难排查的一类 bug。
func TestMarkReadUsesConnectionIdentity(t *testing.T) {
	rd := &fakeReads{}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.1:1000")
	auth(t, p, "tk-1", "ios")

	body := mustEncode(t, &gatewayv1.ReadRequest{Conv: "g:1", Seq: 42})
	if err := p.Send(&gwx.Frame{Cmd: CmdRead, Seq: 3, Payload: body}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdReadAck || f.Seq != 3 {
		t.Fatalf("cmd=%d seq=%d, want CmdReadAck seq 3", f.Cmd, f.Seq)
	}
	var ack gatewayv1.ReadAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		t.Fatalf("decode ack: %v", err)
	}
	if ack.GetConv() != "g:1" || ack.GetLastSeq() != 42 {
		t.Fatalf("ack = %+v", &ack)
	}

	got := rd.lastMark()
	if got == nil {
		t.Fatal("MarkRead 没被调用")
	}
	if got.GetUid() != 7 {
		t.Fatalf("uid = %d, want 7(连接上的身份)", got.GetUid())
	}
}

// 服务端返回的位置可能与请求不同(clamp 或多端已读更远)。
// 网关必须原样透传 —— 它不解释那个数,解释在 ReadService 里。
func TestMarkReadPassesServerPosition(t *testing.T) {
	rd := &fakeReads{markResp: &readv1.MarkReadResponse{State: &readv1.ReadState{
		Conv: "g:1", Uid: 7, LastSeq: 30,
	}}}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.2:1000")
	auth(t, p, "tk-1", "ios")

	body := mustEncode(t, &gatewayv1.ReadRequest{Conv: "g:1", Seq: 999})
	if err := p.Send(&gwx.Frame{Cmd: CmdRead, Seq: 4, Payload: body}); err != nil {
		t.Fatalf("send: %v", err)
	}
	var ack gatewayv1.ReadAck
	if err := proto.Unmarshal(recv(t, p).Payload, &ack); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if ack.GetLastSeq() != 30 {
		t.Fatalf("last_seq = %d, want 30(服务端 clamp 后的值)", ack.GetLastSeq())
	}
}

// 已读上报失败**不断连接**。它是尽力而为的状态上报:失败了客户端下次
// 打开会话再报一次就补回来了。为它踢掉连接,代价远大于收益。
//
// 与 handleSend 的对比是这个断言的重点:Send 必须断,因为那条记录状态
// 不可知;已读不存在"状态不可知",只有"这次没成"。
func TestMarkReadFailureKeepsConnection(t *testing.T) {
	rd := &fakeReads{err: status.Error(codes.Unavailable, "down")}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.3:1000")
	auth(t, p, "tk-1", "ios")

	body := mustEncode(t, &gatewayv1.ReadRequest{Conv: "g:1", Seq: 5})
	if err := p.Send(&gwx.Frame{Cmd: CmdRead, Seq: 5, Payload: body}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd = %d, want CmdError", f.Cmd)
	}

	// 连接还在:再发一次 ping 仍然能拿到 pong。
	if err := p.Send(&gwx.Frame{Cmd: CmdPing, Seq: 6}); err != nil {
		t.Fatalf("ping after failure: %v", err)
	}
	if f := recv(t, p); f.Cmd != CmdPong {
		t.Fatalf("cmd = %d, want CmdPong(连接应保持)", f.Cmd)
	}
}

// 越权映射成 FORBIDDEN,不是 INTERNAL。分开的意义在客户端:前者不该重试
// (你确实不在这个会话里),后者该退避重试。
func TestMarkReadPermissionDeniedIsForbidden(t *testing.T) {
	rd := &fakeReads{err: status.Error(codes.PermissionDenied, "not a member")}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.4:1000")
	auth(t, p, "tk-1", "ios")

	body := mustEncode(t, &gatewayv1.ReadRequest{Conv: "g:1", Seq: 5})
	if err := p.Send(&gwx.Frame{Cmd: CmdRead, Seq: 7, Payload: body}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if e.GetCode() != CodeForbidden {
		t.Fatalf("code = %v, want FORBIDDEN", e.GetCode())
	}
}

func TestReadQueryPassesUIDs(t *testing.T) {
	rd := &fakeReads{}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.5:1000")
	auth(t, p, "tk-1", "ios")

	body := mustEncode(t, &gatewayv1.ReadQuery{Conv: "p:7:8", Uids: []int64{7, 8}})
	if err := p.Send(&gwx.Frame{Cmd: CmdReadQuery, Seq: 8, Payload: body}); err != nil {
		t.Fatalf("send: %v", err)
	}
	if f := recv(t, p); f.Cmd != CmdReadQueryResult || f.Seq != 8 {
		t.Fatalf("cmd=%d seq=%d", f.Cmd, f.Seq)
	}
	rd.mu.Lock()
	defer rd.mu.Unlock()
	if len(rd.queries) != 1 {
		t.Fatalf("queries = %d", len(rd.queries))
	}
	q := rd.queries[0]
	if q.GetUid() != 7 || q.GetConv() != "p:7:8" || len(q.GetUids()) != 2 {
		t.Fatalf("query = %+v", q)
	}
}

// Dialogs 的 payload 现在只承载分页游标(after_conv);uid 仍然来自连接。
// 这条断言守的是"别把 uid 从 payload 里读出来"。
func TestDialogsUsesConnectionIdentity(t *testing.T) {
	rd := &fakeReads{}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.6:1000")
	auth(t, p, "tk-1", "ios")

	// 合法分页请求:游标透传,uid 必须取自连接(7),不是 payload 里能编造的东西。
	if err := p.Send(&gwx.Frame{Cmd: CmdDialogs, Seq: 9, Payload: mustEncode(t, &gatewayv1.DialogsRequest{AfterConv: "g:0"})}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdDialogsResult || f.Seq != 9 {
		t.Fatalf("cmd=%d seq=%d, want CmdDialogsResult seq 9", f.Cmd, f.Seq)
	}
	var res gatewayv1.DialogsResult
	if err := proto.Unmarshal(f.Payload, &res); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(res.GetDialogs()) != 1 || res.GetDialogs()[0].GetUnread() != 5 {
		t.Fatalf("dialogs = %+v", res.GetDialogs())
	}
	rd.mu.Lock()
	defer rd.mu.Unlock()
	if len(rd.dialogs) != 1 || rd.dialogs[0].GetUid() != 7 {
		t.Fatalf("dialogs 请求 = %+v", rd.dialogs)
	}
}

// 非法分页 payload 回 BAD_REQUEST:旧版 CMD_DIALOGS 是空请求,只有新客户端
// 才会带 payload,畸形说明客户端 bug,静默当第一页会让分页永远停在原地。
func TestDialogsMalformedPayload(t *testing.T) {
	rd := &fakeReads{}
	cfg := testConfig()
	cfg.Reads = rd
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.8:1000")
	auth(t, p, "tk-1", "ios")

	if err := p.Send(&gwx.Frame{Cmd: CmdDialogs, Seq: 9, Payload: []byte{0xff, 0x01}}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError {
		t.Fatalf("cmd=%d, want CmdError for malformed dialogs payload", f.Cmd)
	}
}

// 没装 Reads 的部署:三条命令都回 INTERNAL,而不是"看起来成功"。
// 返回一个空的成功应答会让客户端以为"我没有会话",那比报错更糟。
func TestReadCommandsWithoutService(t *testing.T) {
	cfg := testConfig()
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.1.0.7:1000")
	auth(t, p, "tk-1", "ios")

	cases := map[string]*gwx.Frame{
		"read":    {Cmd: CmdRead, Seq: 10, Payload: mustEncode(t, &gatewayv1.ReadRequest{Conv: "g:1", Seq: 1})},
		"query":   {Cmd: CmdReadQuery, Seq: 11, Payload: mustEncode(t, &gatewayv1.ReadQuery{Conv: "g:1"})},
		"dialogs": {Cmd: CmdDialogs, Seq: 12},
	}
	for name, f := range cases {
		if err := p.Send(f); err != nil {
			t.Fatalf("%s: send: %v", name, err)
		}
		got := recv(t, p)
		var e gatewayv1.Error
		if err := proto.Unmarshal(got.Payload, &e); err != nil {
			t.Fatalf("%s: decode: %v", name, err)
		}
		if got.Cmd != CmdError || e.GetCode() != CodeInternal {
			t.Errorf("%s: cmd=%d code=%v, want CmdError/INTERNAL", name, got.Cmd, e.GetCode())
		}
	}
}
