// Package history 实现 HistoryService:带成员校验的历史消息查询。
//
// 它自己不碰数据库,只做三件事:归一化参数、校验调用方能不能读这个会话、
// 把两个方向翻页的结果整理成统一形状。这样权限规则和历史查询的存储实现
// 可以各自改,不必同时动。
package history

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"slices"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/seqmsg"

	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

// 分页的默认值与上限。
//
// 上限存在是因为单条消息的 body 没有大小限制:一次拉太多会撞上 gRPC 的默认
// 消息上限(4MB),那是一个客户端看不出原因、服务端也看不出原因的失败。
// 200 条 × 平均 1KB 还留着一个数量级的余量。
const (
	DefaultLimit = 50
	MaxLimit     = 200
)

// Loader 是消息历史的只读接口。store.Store 实现它。
type Loader interface {
	// LoadRange 倒序取 seq 严格小于 beforeSeq 的最近 limit 条。
	LoadRange(ctx context.Context, conv string, beforeSeq int64, limit int32) ([]seqmsg.Message, error)
	// LoadAfter 正序取 seq 严格大于 afterSeq 的最早 limit 条。
	LoadAfter(ctx context.Context, conv string, afterSeq int64, limit int32) ([]seqmsg.Message, error)
}

// Access 判断一个用户能否读某会话的历史。conv.Store 实现它。
//
// 接口留在本包而不是直接依赖 conv.Store:查询路径不该被会话状态包的
// 存储细节拖住,测试也不需要一个真的 PG。
type Access interface {
	CanAccess(ctx context.Context, conv string, uid int64) (bool, error)
}

type Config struct {
	Loader Loader
	Access Access
	// Limit 为 0 时用 DefaultLimit;超过 MaxLimit 按 MaxLimit 截断。
	Limit  int32
	Logger *slog.Logger
}

type Service struct {
	historyv1.UnimplementedHistoryServiceServer

	loader Loader
	access Access
	limit  int32
	log    *slog.Logger
}

func New(cfg Config) (*Service, error) {
	if cfg.Loader == nil {
		return nil, errors.New("history: Loader is required")
	}
	if cfg.Access == nil {
		return nil, errors.New("history: Access is required")
	}
	if cfg.Limit <= 0 {
		cfg.Limit = DefaultLimit
	}
	if cfg.Limit > MaxLimit {
		cfg.Limit = MaxLimit
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{
		loader: cfg.Loader,
		access: cfg.Access,
		limit:  cfg.Limit,
		log:    cfg.Logger,
	}, nil
}

// List 取一段历史,结果一律按 seq 升序。
//
// 两个方向最终收敛成同一个形状,是为了让客户端只有一套渲染逻辑:它拿到
// 一段消息后总是从上往下画。让每个客户端分别为「往上翻」和「补缺口」写
// 两套顺序处理,那个约定迟早会在某个客户端上写错。
func (s *Service) List(ctx context.Context, req *historyv1.ListRequest) (*historyv1.ListResponse, error) {
	if req.GetUid() <= 0 {
		// uid 由上层认证后填入。为 0 说明调用方没做认证,不是「匿名用户」。
		return nil, status.Error(codes.Unauthenticated, "uid is required")
	}
	if req.GetConv() == "" {
		return nil, status.Error(codes.InvalidArgument, "conv is required")
	}

	ok, err := s.access.CanAccess(ctx, req.GetConv(), req.GetUid())
	if err != nil {
		s.log.Error("access check failed", "conv", req.GetConv(), "uid", req.GetUid(), "err", err)
		return nil, status.Error(codes.Internal, "access check failed")
	}
	if !ok {
		// 不区分「会话不存在」「不是成员」「已退群」:分开报错等于确认了
		// 「这个会话存在」,那本身就是一条不该泄露的信息。
		return nil, status.Error(codes.PermissionDenied, "not a member of this conversation")
	}

	limit := s.limit
	if req.GetLimit() > 0 {
		limit = min(req.GetLimit(), MaxLimit)
	}
	// 多取一条用来判断 has_more,不必再打一次 COUNT。
	fetch := limit + 1

	msgs, hasMore, err := s.load(ctx, req, fetch, limit)
	if err != nil {
		s.log.Error("load history failed",
			"conv", req.GetConv(), "direction", req.GetDirection(),
			"seq", req.GetSeq(), "err", err)
		return nil, status.Error(codes.Internal, "load history failed")
	}

	out := make([]*historyv1.Message, len(msgs))
	for i, m := range msgs {
		out[i] = &historyv1.Message{
			Seq:    m.Seq,
			Sender: m.Sender,
			Kind:   m.Kind,
			Body:   m.Body,
			Ts:     m.Ts,
		}
	}
	return &historyv1.ListResponse{Msgs: out, HasMore: hasMore}, nil
}

// load 按方向取数,统一返回升序、且不超过 limit 条。
func (s *Service) load(ctx context.Context, req *historyv1.ListRequest, fetch, limit int32) ([]seqmsg.Message, bool, error) {
	if req.GetDirection() == historyv1.Direction_DIRECTION_FORWARD {
		msgs, err := s.loader.LoadAfter(ctx, req.GetConv(), req.GetSeq(), fetch)
		if err != nil {
			return nil, false, err
		}
		// LoadAfter 已经是升序,多出的那条在末尾(最大的)。
		if int32(len(msgs)) > limit {
			return msgs[:limit], true, nil
		}
		return msgs, false, nil
	}

	// BACKWARD 与 UNSPECIFIED 同义:未指定方向时用户想看的是「最近的」。
	before := req.GetSeq()
	if before == 0 {
		before = math.MaxInt64
	}
	msgs, err := s.loader.LoadRange(ctx, req.GetConv(), before, fetch)
	if err != nil {
		return nil, false, err
	}
	// LoadRange 是倒序,翻转过来;多出的那条翻转后在开头(最小的)。
	slices.Reverse(msgs)
	if int32(len(msgs)) > limit {
		return msgs[1:], true, nil
	}
	return msgs, false, nil
}
