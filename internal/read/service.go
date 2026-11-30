package read

import (
	"context"
	"errors"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// Access 判断一个用户能否读某会话。conv.Store 实现它。
//
// 与 history.Access 同形但不是同一个接口:两个包各定义一次,是为了让
// 任何一方加方法时不会波及另一方。多一个接口的成本远低于两个不相干的
// 服务被一个共享接口耦住。
type Access interface {
	CanAccess(ctx context.Context, conv string, uid int64) (bool, error)
}

// Reader 是已读位置的读写接口。*Store 实现它,测试用 fake。
//
// 名字不叫 Store:那个名字已经被具体实现占了(store.go),而"接口与实现
// 同名"在同一个包里只能二选一。history 那边叫 Loader,这里叫 Reader。
type Reader interface {
	MarkRead(ctx context.Context, convID string, uid int64, seq int64) (State, error)
	GetReads(ctx context.Context, convID string, uids []int64) ([]State, error)
	ListDialogs(ctx context.Context, uid int64, afterConv string, limit int32) ([]Dialog, error)
}

const (
	// defaultDialogsLimit / maxDialogsLimit 是会话列表的分页默认值与上限。
	defaultDialogsLimit = 500
	maxDialogsLimit     = 1000
)

type Config struct {
	Store  Reader
	Access Access
	Logger *slog.Logger

	// Receipts 为空时已读回执不推送,行为退化为纯拉取(GetReads)。
	// 形态 A/B 都应该配:回执是 MarkRead 的事后通知,不配只是客户端
	// 的"对方已读"显示变钝,不影响任何状态正确性。
	Receipts ReceiptPub
}

type Service struct {
	readv1.UnimplementedReadServiceServer

	st       Reader
	access   Access
	log      *slog.Logger
	receipts ReceiptPub
}

func New(cfg Config) (*Service, error) {
	if cfg.Store == nil {
		return nil, errors.New("read: Store is required")
	}
	if cfg.Access == nil {
		return nil, errors.New("read: Access is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{st: cfg.Store, access: cfg.Access, log: cfg.Logger, receipts: cfg.Receipts}, nil
}

// MarkRead 上报已读位置。
//
// 失败语义与消息类 RPC 不同:这里没有业务拒绝分支,越权就是 PermissionDenied。
// 已读上报是尽力而为的 —— 客户端收到任何错误都可以丢弃,下次打开会话再报
// 一次。为它设计一套 oneof 只会让调用方多写一个分支,而那个分支的处置动作
// 与"网络失败了"完全一样。
func (s *Service) MarkRead(ctx context.Context, req *readv1.MarkReadRequest) (*readv1.MarkReadResponse, error) {
	if req.GetUid() <= 0 || req.GetConv() == "" {
		return nil, status.Error(codes.InvalidArgument, "uid and conv are required")
	}
	if req.GetSeq() < 0 {
		return nil, status.Error(codes.InvalidArgument, "seq must not be negative")
	}
	if err := s.checkAccess(ctx, req.GetConv(), req.GetUid()); err != nil {
		return nil, err
	}

	st, err := s.st.MarkRead(ctx, req.GetConv(), req.GetUid(), req.GetSeq())
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "mark read: %v", err)
	}
	s.publishReceipt(req.GetConv(), st)
	return &readv1.MarkReadResponse{State: &readv1.ReadState{
		Conv: st.Conv, Uid: st.UID, LastSeq: st.LastSeq, UpdatedTs: st.UpdatedTS,
	}}, nil
}

// GetReads 查已读位置。
//
// 权限:你得在这个会话里,才能看别人的已读。这条不只是隐私 ——
// 不加的话,任何持令牌的调用方都能枚举任意会话的成员活跃度。
func (s *Service) GetReads(ctx context.Context, req *readv1.GetReadsRequest) (*readv1.GetReadsResponse, error) {
	if req.GetUid() <= 0 || req.GetConv() == "" {
		return nil, status.Error(codes.InvalidArgument, "uid and conv are required")
	}
	uids := req.GetUids()
	if len(uids) == 0 {
		// 空表示"查自己"。这不是省事:客户端在单聊里查对方时会显式传两个
		// uid,而"查自己"是同步已读位置(换设备)时最常见的用法。
		uids = []int64{req.GetUid()}
	}
	if len(uids) > MaxQueryUIDs {
		// 截断而不是报错:客户端多传了几个不该让整次查询失败。
		// 但也不静默 —— 服务端日志留一条,否则"为什么只回来了 200 个"
		// 会变成一次无从查起的排查。
		s.log.Warn("GetReads: uids truncated", "conv", req.GetConv(), "want", len(uids), "max", MaxQueryUIDs)
		uids = uids[:MaxQueryUIDs]
	}
	if err := s.checkAccess(ctx, req.GetConv(), req.GetUid()); err != nil {
		return nil, err
	}

	states, err := s.st.GetReads(ctx, req.GetConv(), uids)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "get reads: %v", err)
	}
	out := make([]*readv1.ReadState, 0, len(states))
	for _, st := range states {
		out = append(out, &readv1.ReadState{
			Conv: st.Conv, Uid: st.UID, LastSeq: st.LastSeq, UpdatedTs: st.UpdatedTS,
		})
	}
	return &readv1.GetReadsResponse{Reads: out}, nil
}

// ListDialogs 返回我的群会话与未读数。
//
// 权限由 uid 本身表达(只能查自己的),不需要额外判定 —— 传别人的 uid
// 只可能来自网关的 bug,而网关的 uid 来自连接认证。
// ListDialogs 返回我的群会话与未读数。
//
// 分页:按 conv_id 升序,游标是上一页末条的 conv_id。limit 默认 500、
// 上限 1000 —— 不设上限时一个有几千群的用户一次能拉回全部会话,单次响应
// 会撞上 gRPC 的默认 4MB 消息上限。
func (s *Service) ListDialogs(ctx context.Context, req *readv1.ListDialogsRequest) (*readv1.ListDialogsResponse, error) {
	if req.GetUid() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "uid is required")
	}
	limit := req.GetLimit()
	if limit <= 0 {
		limit = defaultDialogsLimit
	}
	if limit > maxDialogsLimit {
		limit = maxDialogsLimit
	}
	ds, err := s.st.ListDialogs(ctx, req.GetUid(), req.GetAfterConv(), limit)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "list dialogs: %v", err)
	}
	out := make([]*readv1.Dialog, 0, len(ds))
	for _, d := range ds {
		out = append(out, &readv1.Dialog{
			Conv:        d.Conv,
			Name:        d.Name,
			Avatar:      d.Avatar,
			MemberCount: d.MemberCount,
			OwnerUid:    d.OwnerUID,
			LastSeq:     d.LastSeq,
			LastReadSeq: d.LastReadSeq,
			Unread:      d.Unread,
		})
	}
	return &readv1.ListDialogsResponse{Dialogs: out}, nil
}

// checkAccess 把"能不能读这个会话"翻成 gRPC status。
//
// 会话不存在与不是成员合并成 PermissionDenied:分开报错等于告诉调用方
// "这个 conv_id 存在,只是你不在里面",那是一条可以用来枚举会话的信息。
func (s *Service) checkAccess(ctx context.Context, convID string, uid int64) error {
	ok, err := s.access.CanAccess(ctx, convID, uid)
	if err != nil {
		return status.Errorf(codes.Unavailable, "access check: %v", err)
	}
	if !ok {
		return status.Error(codes.PermissionDenied, "not a member of this conversation")
	}
	return nil
}
