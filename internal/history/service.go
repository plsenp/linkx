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

	"github.com/plsenp/linkx/internal/archive"
	"github.com/plsenp/linkx/internal/seqmsg"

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
	// MaxPageBytes 是单页消息正文的字节预算(粗估 + protobuf 信封)。
	//
	// MaxLimit 的 200 是按平均 1KB 估的;单条 body 没有服务端上限(只受
	// 网关帧 64KB / gRPC 上限约束),200 × 64KB ≈ 12.5MiB —— 虽然服务间
	// gRPC 已提到 16MiB,一次 12MB 的响应对客户端仍是明显的卡顿与内存尖峰。
	// 4MiB 让「条数上限」与「字节上限」同时生效,后者在小 body 时永不触发。
	MaxPageBytes = 4 << 20
	// messageOverheadBytes 是单条 protobuf Message 信封的粗估
	// (seq/sender/kind/ts 字段 + tag + 长度前缀)。
	messageOverheadBytes = 64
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

// Exports 是冷读导出任务的读写接口。archive.Tasks 实现它。
//
// 放在接口后面而不是直接拿 *archive.Tasks:本包的测试不需要一个真的 PG,
// 而且「导出任务」将来可能换成另一套实现(比如队列服务),那时只换实现。
type Exports interface {
	Create(ctx context.Context, req archive.CreateRequest) (archive.Task, error)
	Get(ctx context.Context, taskID string, uid int64) (archive.Task, error)
	RefreshToken(ctx context.Context, taskID string, uid int64) (archive.Task, error)
}

// Cold 回答「比某一页更早的数据在不在、在哪」。archive.Index 实现它。
//
// 可选依赖:nil 时 List 的 older 恒为零值(NONE),冷读 RPC 返回 Unimplemented。
// 这样只关心热数据的部署(比如测试、没有对象存储的环境)不必装配它。
//
// 一个方法也单独定义:让 archive.Index 不必知道导出任务的存在。
type Cold interface {
	Older(ctx context.Context, convID string, beforeSeq int64) (archive.OlderState, error)
}

type Config struct {
	Loader Loader
	Access Access
	// Exports 为 nil 时三个导出 RPC 返回 Unimplemented。
	Exports Exports
	// Cold 为 nil 时 ListResponse.older 恒为 NONE。
	Cold Cold
	// Limit 为 0 时用 DefaultLimit;超过 MaxLimit 按 MaxLimit 截断。
	Limit  int32
	Logger *slog.Logger
}

type Service struct {
	historyv1.UnimplementedHistoryServiceServer

	loader  Loader
	access  Access
	exports Exports
	cold    Cold
	limit   int32
	log     *slog.Logger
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
		loader:  cfg.Loader,
		access:  cfg.Access,
		exports: cfg.Exports,
		cold:    cfg.Cold,
		limit:   cfg.Limit,
		log:     cfg.Logger,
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

	if err := s.canAccess(ctx, req.GetConv(), req.GetUid()); err != nil {
		return nil, err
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

	// 按字节预算截断:超预算时丢离锚点最远的那一端(BACKWARD 保留最新一段,
	// FORWARD 保留最早一段),并在响应里置 has_more —— 客户端继续翻页能拿全。
	forward := req.GetDirection() == historyv1.Direction_DIRECTION_FORWARD
	var truncated bool
	msgs, truncated = capPageBytes(msgs, MaxPageBytes, forward)
	if truncated {
		hasMore = true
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
	resp := &historyv1.ListResponse{Msgs: out, HasMore: hasMore}
	s.fillOlder(ctx, req, msgs, hasMore, resp)
	return resp, nil
}

// capPageBytes 按字节预算截断一页,返回 (保留的消息, 是否截断)。
//
// 截断方向与翻页语义一致:
//   - FORWARD(从旧到新):保留开头(离锚点近的),客户端用末尾 seq 继续向前;
//   - BACKWARD(从新到旧):保留末尾(最新一段),客户端用开头 seq 继续向旧翻。
func capPageBytes(msgs []seqmsg.Message, maxBytes int64, forward bool) ([]seqmsg.Message, bool) {
	if maxBytes <= 0 || len(msgs) == 0 {
		return msgs, false
	}
	var total int64
	for _, m := range msgs {
		total += int64(len(m.Body)) + messageOverheadBytes
	}
	if total <= maxBytes {
		return msgs, false
	}
	if forward {
		var kept int
		var acc int64
		for _, m := range msgs {
			acc += int64(len(m.Body)) + messageOverheadBytes
			if acc > maxBytes {
				break
			}
			kept++
		}
		return msgs[:kept], true
	}
	var kept int
	var acc int64
	for i := len(msgs) - 1; i >= 0; i-- {
		acc += int64(len(msgs[i].Body)) + messageOverheadBytes
		if acc > maxBytes {
			break
		}
		kept++
	}
	return msgs[len(msgs)-kept:], true
}

// fillOlder 回答「热表到头之后还剩什么」。
//
// 只在 has_more=false 时判定:取满了说明热的还有,冷区的事这一页不必管,
// 客户端翻完热的自然会再来问。这样每页最多多一次点查,而不是每次都打。
func (s *Service) fillOlder(ctx context.Context, req *historyv1.ListRequest, msgs []seqmsg.Message, hasMore bool, resp *historyv1.ListResponse) {
	if s.cold == nil || hasMore {
		return
	}

	// 锚点是「比它更早的那一段」的上界。
	//
	// 空页也必须判:一个会话的所有消息都归档了,热表一条不剩,BACKWARD
	// 就会返回空页 —— 如果此时不答 older,客户端得到的是「空 + 到底了」,
	// 再也没有机会发现更早的历史还在对象存储里。
	//
	//   BACKWARD 空页:从 seq=0 开始 = 从最新开始,上界取最大值
	//   FORWARD  空页:热表没有更新的,缺口在 req.Seq+1 处
	anchor := int64(math.MaxInt64)
	if len(msgs) > 0 {
		anchor = msgs[0].Seq
	} else if req.GetDirection() == historyv1.Direction_DIRECTION_FORWARD {
		anchor = req.GetSeq() + 1
	}

	// 一个查询回答两个问题:更早的在哪(older),以及 FORWARD 的缺口是不是
	// 落在冷区(gap_in_cold)。拆成两次查会在两次之间被归档提交穿过,
	// 得到一个自相矛盾的组合。
	st, err := s.cold.Older(ctx, req.GetConv(), anchor)
	if err != nil {
		// 判定失败不等于「没有」:宁可不给 gap 标记,也不要让客户端
		// 因为一次库抖动跳过一次补缺口。
		s.log.Warn("older state check failed", "conv", req.GetConv(), "anchor", anchor, "err", err)
		return
	}
	// 客户端带的锚点比本页第一条还小,中间那段既不在这一页也不在热表里 ——
	// 如果它在冷区,客户端必须先补上,否则本地存储会留一个永久空洞。
	if req.GetDirection() == historyv1.Direction_DIRECTION_FORWARD &&
		anchor > req.GetSeq()+1 && st == archive.OlderArchived {
		resp.GapInCold = true
	}
	resp.Older = olderToProto(st)
}

func olderToProto(s archive.OlderState) historyv1.OlderState {
	switch s {
	case archive.OlderArchived:
		return historyv1.OlderState_OLDER_STATE_ARCHIVED
	case archive.OlderExpired:
		return historyv1.OlderState_OLDER_STATE_EXPIRED
	default:
		return historyv1.OlderState_OLDER_STATE_UNSPECIFIED
	}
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
