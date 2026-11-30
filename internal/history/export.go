package history

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/archive"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

// 冷读导出。三个 RPC 共用同一套参数校验与错误映射,区别只在做哪一步:
// 建任务、查状态、重签令牌。

// CreateExport 建一个导出任务。
//
// 权限在这里判一次(决定要不要建),worker 执行前还会再判一次(决定要不要
// 真读对象)。中间的窗口可能很长 —— 用户可能刚退群,而导出的是整个会话
// 的历史,不是一条消息。
func (s *Service) CreateExport(ctx context.Context, req *historyv1.CreateExportRequest) (*historyv1.CreateExportResponse, error) {
	if s.exports == nil {
		return nil, status.Error(codes.Unimplemented, "cold export is not available on this deployment")
	}
	if err := checkIdentity(req.GetUid(), req.GetConv()); err != nil {
		return nil, err
	}
	if err := s.canAccess(ctx, req.GetConv(), req.GetUid()); err != nil {
		return nil, err
	}

	task, err := s.exports.Create(ctx, archive.CreateRequest{
		ConvID:    req.GetConv(),
		UID:       req.GetUid(),
		Direction: directionToStore(req.GetDirection()),
		AnchorSeq: req.GetSeq(),
		MaxMsgs:   req.GetLimit(),
	})
	if errors.Is(err, archive.ErrQuotaExceeded) {
		// 配额是可预期的拒绝(不是故障):客户端应稍后再试,而不是重试风暴。
		return nil, status.Error(codes.ResourceExhausted, "too many active export tasks")
	}
	if err != nil {
		s.log.Error("create export failed", "conv", req.GetConv(), "uid", req.GetUid(), "err", err)
		return nil, status.Error(codes.Internal, "create export failed")
	}
	return &historyv1.CreateExportResponse{Task: taskToProto(task)}, nil
}

// GetExport 查任务状态。
func (s *Service) GetExport(ctx context.Context, req *historyv1.GetExportRequest) (*historyv1.GetExportResponse, error) {
	task, err := s.loadTask(ctx, req.GetUid(), req.GetTaskId(), false)
	if err != nil {
		return nil, err
	}
	return &historyv1.GetExportResponse{Task: taskToProto(task)}, nil
}

// RefreshExport 重签下载令牌。
//
// 只对 READY 的任务生效:还在跑的任务没有令牌可签,重签等于制造一个
// 「有令牌但下不了」的状态。未就绪时原样返回,客户端看 status 自己决定。
func (s *Service) RefreshExport(ctx context.Context, req *historyv1.RefreshExportRequest) (*historyv1.RefreshExportResponse, error) {
	task, err := s.loadTask(ctx, req.GetUid(), req.GetTaskId(), true)
	if err != nil {
		return nil, err
	}
	return &historyv1.RefreshExportResponse{Task: taskToProto(task)}, nil
}

func (s *Service) loadTask(ctx context.Context, uid int64, taskID string, refresh bool) (archive.Task, error) {
	if s.exports == nil {
		return archive.Task{}, status.Error(codes.Unimplemented, "cold export is not available on this deployment")
	}
	if uid <= 0 {
		return archive.Task{}, status.Error(codes.Unauthenticated, "uid is required")
	}
	if taskID == "" {
		return archive.Task{}, status.Error(codes.InvalidArgument, "task_id is required")
	}

	var (
		task archive.Task
		err  error
	)
	if refresh {
		task, err = s.exports.RefreshToken(ctx, taskID, uid)
	} else {
		task, err = s.exports.Get(ctx, taskID, uid)
	}
	switch {
	case errors.Is(err, archive.ErrTaskNotFound):
		// 不存在与不属于你合并成一个回答:分开报错等于确认「这个 task_id
		// 存在,只是不是你的」,那本身就是信息泄露。
		return archive.Task{}, status.Error(codes.NotFound, "task not found")
	case errors.Is(err, archive.ErrTaskForbidden):
		return archive.Task{}, status.Error(codes.PermissionDenied, "task not found")
	case err != nil:
		s.log.Error("load export failed", "task", taskID, "err", err)
		return archive.Task{}, status.Error(codes.Internal, "load export failed")
	}
	return task, nil
}

func checkIdentity(uid int64, conv string) error {
	if uid <= 0 {
		return status.Error(codes.Unauthenticated, "uid is required")
	}
	if conv == "" {
		return status.Error(codes.InvalidArgument, "conv is required")
	}
	return nil
}

func (s *Service) canAccess(ctx context.Context, conv string, uid int64) error {
	ok, err := s.access.CanAccess(ctx, conv, uid)
	if err != nil {
		s.log.Error("access check failed", "conv", conv, "uid", uid, "err", err)
		return status.Error(codes.Internal, "access check failed")
	}
	if !ok {
		return status.Error(codes.PermissionDenied, "not a member of this conversation")
	}
	return nil
}

func directionToStore(d historyv1.Direction) int16 {
	if d == historyv1.Direction_DIRECTION_FORWARD {
		return archive.DirForward
	}
	return archive.DirBackward
}

func statusToProto(st int16) historyv1.ExportStatus {
	switch st {
	case archive.StatusPending:
		return historyv1.ExportStatus_EXPORT_STATUS_PENDING
	case archive.StatusRunning:
		return historyv1.ExportStatus_EXPORT_STATUS_RUNNING
	case archive.StatusReady:
		return historyv1.ExportStatus_EXPORT_STATUS_READY
	case archive.StatusFailed:
		return historyv1.ExportStatus_EXPORT_STATUS_FAILED
	default:
		return historyv1.ExportStatus_EXPORT_STATUS_UNSPECIFIED
	}
}

// taskToProto 把存储层的任务转成协议形状。
//
// download_path 只在真的有对象时才给:空结果的任务(冷区没有数据了)会
// READY 但 object_key 为空,给它一个下载地址等于让客户端去取一个不存在的
// 文件。rows=0 本身就是「没有了」的信号。
func taskToProto(t archive.Task) *historyv1.ExportTask {
	out := &historyv1.ExportTask{
		TaskId:          t.ID,
		Status:          statusToProto(t.Status),
		Rows:            t.Rows,
		Bytes:           t.Bytes,
		FirstSeq:        t.FirstSeq,
		LastSeq:         t.LastSeq,
		HasMoreCold:     t.HasMoreCold,
		TokenExpiresAt:  t.TokenExpiresAt,
		ObjectExpiresAt: t.ObjectExpiresAt,
		Error:           t.Error,
	}
	if t.ObjectKey != "" {
		out.DownloadPath = "/v1/cold/export/" + t.ID
		out.DownloadToken = t.Token
	}
	return out
}
