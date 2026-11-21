package gateway

// 冷读导出命令的单元测试。
//
// 这层验的是「命令字 → 请求构造 → 应答帧」的翻译,以及错误码映射;
// 导出的实际行为(裁多少条、对象怎么拼)在 archive 包的集成测试里。

import (
	"context"
	"testing"

	"github.com/plsenp/gwx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

type fakeExports struct {
	createReq *historyv1.CreateExportRequest
	getReq    *historyv1.GetExportRequest
	refReq    *historyv1.RefreshExportRequest
	task      *historyv1.ExportTask
	err       error
}

func (f *fakeExports) CreateExport(_ context.Context, req *historyv1.CreateExportRequest) (*historyv1.CreateExportResponse, error) {
	f.createReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &historyv1.CreateExportResponse{Task: f.task}, nil
}

func (f *fakeExports) GetExport(_ context.Context, req *historyv1.GetExportRequest) (*historyv1.GetExportResponse, error) {
	f.getReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &historyv1.GetExportResponse{Task: f.task}, nil
}

func (f *fakeExports) RefreshExport(_ context.Context, req *historyv1.RefreshExportRequest) (*historyv1.RefreshExportResponse, error) {
	f.refReq = req
	if f.err != nil {
		return nil, f.err
	}
	return &historyv1.RefreshExportResponse{Task: f.task}, nil
}

func exportOf(t *testing.T, f *gwx.Frame) *gatewayv1.ExportCreateResult {
	t.Helper()
	var out gatewayv1.ExportCreateResult
	if err := proto.Unmarshal(f.Payload, &out); err != nil {
		t.Fatalf("unmarshal ExportCreateResult: %v", err)
	}
	return &out
}

func exportGetOf(t *testing.T, f *gwx.Frame) *gatewayv1.ExportGetResult {
	t.Helper()
	var out gatewayv1.ExportGetResult
	if err := proto.Unmarshal(f.Payload, &out); err != nil {
		t.Fatalf("unmarshal ExportGetResult: %v", err)
	}
	return &out
}

// uid 必须取自连接,不能被 payload 覆盖 —— 导出的是一整个会话的历史。
func TestExportCreateUsesConnectionUID(t *testing.T) {
	ex := &fakeExports{task: &historyv1.ExportTask{TaskId: "t1", Status: historyv1.ExportStatus_EXPORT_STATUS_PENDING}}
	cfg := testConfig()
	cfg.Exports = ex
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.0.0.1:1000")
	auth(t, p, "tk-1", "dev") // tk-1 → uid 7

	if err := p.Send(&gwx.Frame{
		Cmd: CmdExportCreate, Seq: 21,
		Payload: mustEncode(t, &gatewayv1.ExportCreateRequest{
			Conv: "g:1", Direction: historyv1.Direction_DIRECTION_BACKWARD, Seq: 100, Limit: 300,
		}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdExportCreateResult {
		t.Fatalf("cmd = %d, payload %q", f.Cmd, f.Payload)
	}
	if f.Seq != 21 {
		t.Fatalf("seq = %d, want 21", f.Seq)
	}
	if ex.createReq.GetUid() != 7 {
		t.Fatalf("uid = %d, want 7(取自连接)", ex.createReq.GetUid())
	}
	if ex.createReq.GetConv() != "g:1" || ex.createReq.GetSeq() != 100 || ex.createReq.GetLimit() != 300 {
		t.Fatalf("参数没透传: %+v", ex.createReq)
	}
	if exportOf(t, f).GetTask().GetTaskId() != "t1" {
		t.Fatal("任务没回传")
	}
}

func TestExportGetRefreshSwitchesRPC(t *testing.T) {
	ex := &fakeExports{task: &historyv1.ExportTask{TaskId: "t1", Status: historyv1.ExportStatus_EXPORT_STATUS_READY}}
	cfg := testConfig()
	cfg.Exports = ex
	_, tr := start(t, cfg, &fakeSender{})
	p := connect(t, tr, "10.0.0.1:1000")
	auth(t, p, "tk-1", "dev")

	// 普通查询走 GetExport。
	if err := p.Send(&gwx.Frame{
		Cmd: CmdExportGet, Seq: 1,
		Payload: mustEncode(t, &gatewayv1.ExportGetRequest{TaskId: "t1"}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	recv(t, p)
	if ex.getReq == nil || ex.refReq != nil {
		t.Fatal("refresh=false 时不该调 RefreshExport")
	}

	// refresh=true 走 RefreshExport。
	if err := p.Send(&gwx.Frame{
		Cmd: CmdExportGet, Seq: 2,
		Payload: mustEncode(t, &gatewayv1.ExportGetRequest{TaskId: "t1", Refresh: true}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	recv(t, p)
	if ex.refReq == nil || ex.refReq.GetTaskId() != "t1" {
		t.Fatal("refresh=true 时应当调 RefreshExport")
	}
}

// 权限拒绝映射成 FORBIDDEN,而不是 INTERNAL:后者会让客户端反复重试
// 一个永远不会成功的请求。
func TestExportErrorCodes(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want gatewayv1.ErrorCode
	}{
		{"forbidden", status.Error(codes.PermissionDenied, "no"), CodeForbidden},
		{"notfound", status.Error(codes.NotFound, "gone"), CodeNotFound},
		{"badrequest", status.Error(codes.InvalidArgument, "bad"), CodeBadRequest},
		{"internal", status.Error(codes.Internal, "boom"), CodeInternal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.Exports = &fakeExports{err: tc.err}
			_, tr := start(t, cfg, &fakeSender{})
			p := connect(t, tr, "10.0.0.1:1000")
			auth(t, p, "tk-1", "dev")

			if err := p.Send(&gwx.Frame{
				Cmd: CmdExportGet, Seq: 5,
				Payload: mustEncode(t, &gatewayv1.ExportGetRequest{TaskId: "t1"}),
			}); err != nil {
				t.Fatalf("send: %v", err)
			}
			f := recv(t, p)
			if f.Cmd != CmdError {
				t.Fatalf("cmd = %d", f.Cmd)
			}
			if got := errorOf(t, f).Code; got != tc.want {
				t.Fatalf("code = %v, want %v", got, tc.want)
			}
		})
	}
}

// 没装配 Exports 的部署:命令要明确回错误,而不是静默不回。
func TestExportWithoutStore(t *testing.T) {
	_, tr := start(t, testConfig(), &fakeSender{})
	p := connect(t, tr, "10.0.0.1:1000")
	auth(t, p, "tk-1", "dev")

	if err := p.Send(&gwx.Frame{
		Cmd: CmdExportCreate, Seq: 3,
		Payload: mustEncode(t, &gatewayv1.ExportCreateRequest{Conv: "g:1"}),
	}); err != nil {
		t.Fatalf("send: %v", err)
	}
	f := recv(t, p)
	if f.Cmd != CmdError || errorOf(t, f).Code != CodeInternal {
		t.Fatalf("cmd = %d code = %v", f.Cmd, errorOf(t, f).Code)
	}
}
