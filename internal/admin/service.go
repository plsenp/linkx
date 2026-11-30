package admin

import (
	"context"
	"time"

	"github.com/plsenp/linkx/internal/conv"
	adminv1 "github.com/plsenp/linkx/proto/linkx/admin/v1"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MaxPage 是单页上限。后台一页 500 条足够人工消费;更大的翻页
// 需求意味着应该在用导出接口而不是交互式查询。
const MaxPage = 500

// DefaultPage 是未指定 limit 时的默认值。
const DefaultPage = 100

// defaultSearchWindow 是无 conv / 无 ts 下界检索的默认时间窗(见 SearchMessages)。
const defaultSearchWindow = 7 * 24 * time.Hour

// Queries 是 service 对 store 的依赖视图。抽接口不是为了装饰:
// service 层的策略逻辑(过滤必填、limit 夹取、游标构造)要能脱离
// PG 单测 —— fake 四个方法比起一个测试库便宜得多。
type Queries interface {
	SearchMessages(ctx context.Context, f MsgFilter, c Cursor, asc bool, limit int) ([]AdminMsg, error)
	ListMembers(ctx context.Context, convID string) ([]AdminMember, error)
	ListConvsOfUser(ctx context.Context, uid int64) ([]AdminConvBrief, error)
	GetConv(ctx context.Context, convID string) (AdminConv, error)
}

// Service 实现 linkx.admin.v1.AdminService。只读,零可变状态,
// 并发安全来自 Store 的 pgxpool。
type Service struct {
	adminv1.UnimplementedAdminServiceServer
	st Queries
}

func NewService(st Queries) *Service {
	return &Service{st: st}
}

// SearchMessages 过滤条件至少一项,否则拒绝。这是策略,不是优化:
// 无过滤的全表扫描在管理查询里没有合理场景,只能来自误用。
func (s *Service) SearchMessages(ctx context.Context, req *adminv1.SearchMessagesRequest) (*adminv1.SearchMessagesResponse, error) {
	f := MsgFilter{
		Conv:   req.GetConv(),
		Sender: req.GetSender(),
		TsFrom: req.GetTsFrom(),
		TsTo:   req.GetTsTo(),
		Kind:   req.GetKind(),
	}
	if f.Conv == "" && f.Sender <= 0 && f.TsFrom <= 0 && f.TsTo <= 0 && f.Kind == "" {
		return nil, status.Error(codes.InvalidArgument,
			"at least one filter required (conv/sender/ts_from/ts_to/kind)")
	}
	if f.TsFrom > 0 && f.TsTo > 0 && f.TsFrom >= f.TsTo {
		return nil, status.Error(codes.InvalidArgument, "ts_from must be < ts_to")
	}

	// 性能护栏:sender-only / kind-only 查询没有可用索引 —— conv_msg 只有
	// PK(conv_id,seq) 与 (ts,conv_id,seq),既无 conv 又无 ts 下界时 PG 会
	// 扫全部 64 个分区再排序。后台是低流量运营场景,不值得为它给每条消息
	// 多维护两个索引;补一个时间窗(默认近 7 天)让查询走 (ts,conv_id,seq)
	// 索引,同时把「无边界搜索」的代价限制在窗口内。
	if f.Conv == "" && f.TsFrom <= 0 {
		from := time.Now().Add(-defaultSearchWindow)
		if f.TsTo > 0 {
			// TsTo 是独占上界:窗口必须落在它之前,否则区间为空。
			from = time.UnixMilli(f.TsTo).Add(-defaultSearchWindow)
		}
		f.TsFrom = from.UnixMilli()
	}

	limit := int(req.GetLimit())
	switch {
	case limit <= 0:
		limit = DefaultPage
	case limit > MaxPage:
		limit = MaxPage
	}
	c := Cursor{Ts: req.GetCursor().GetTs(), Conv: req.GetCursor().GetConv(), Seq: req.GetCursor().GetSeq()}

	// 多取一条用来判断有没有下一页,不必 COUNT 全量。
	fetch := limit + 1
	msgs, err := s.st.SearchMessages(ctx, f, c, req.GetAscending(), fetch)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "search: %v", err)
	}

	resp := &adminv1.SearchMessagesResponse{}
	if len(msgs) > limit {
		msgs = msgs[:limit]
		last := msgs[len(msgs)-1]
		resp.NextCursor = &adminv1.SearchCursor{Ts: last.Ts, Conv: last.Conv, Seq: last.Seq}
	}
	resp.Msgs = make([]*adminv1.FoundMessage, len(msgs))
	for i, m := range msgs {
		resp.Msgs[i] = &adminv1.FoundMessage{
			Conv:   m.Conv,
			Seq:    m.Seq,
			Sender: m.Sender,
			Kind:   m.Kind,
			Body:   m.Body,
			Ts:     m.Ts,
		}
	}
	return resp, nil
}

// ListMembers 会话不存在时也返回空列表而不是 NotFound:成员表按
// conv_id 查,空结果天然兼容「会话从没有成员」和「会话不存在」两种
// 情况 —— 后台通常先用 GetConv 确认存在性,这里保持查询便宜。
func (s *Service) ListMembers(ctx context.Context, req *adminv1.ListMembersRequest) (*adminv1.ListMembersResponse, error) {
	if req.GetConv() == "" {
		return nil, status.Error(codes.InvalidArgument, "conv is required")
	}
	rows, err := s.st.ListMembers(ctx, req.GetConv())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list members: %v", err)
	}
	resp := &adminv1.ListMembersResponse{Members: make([]*adminv1.Member, len(rows))}
	for i, m := range rows {
		resp.Members[i] = &adminv1.Member{
			Uid:        m.UID,
			Role:       roleToProto(m.Role),
			State:      int32(m.State),
			MutedUntil: m.MutedUntil,
			JoinedTs:   m.JoinedTs,
		}
	}
	return resp, nil
}

func (s *Service) ListConvsOfUser(ctx context.Context, req *adminv1.ListConvsOfUserRequest) (*adminv1.ListConvsOfUserResponse, error) {
	if req.GetUid() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "uid is required")
	}
	rows, err := s.st.ListConvsOfUser(ctx, req.GetUid())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "list convs: %v", err)
	}
	resp := &adminv1.ListConvsOfUserResponse{Convs: make([]*adminv1.ConvBrief, len(rows))}
	for i, b := range rows {
		resp.Convs[i] = &adminv1.ConvBrief{
			ConvId:   b.ConvID,
			MyRole:   roleToProto(b.Role),
			JoinedTs: b.JoinedTs,
		}
	}
	return resp, nil
}

func (s *Service) GetConv(ctx context.Context, req *adminv1.GetConvRequest) (*adminv1.GetConvResponse, error) {
	if req.GetConv() == "" {
		return nil, status.Error(codes.InvalidArgument, "conv is required")
	}
	c, err := s.st.GetConv(ctx, req.GetConv())
	if err != nil {
		if err == ErrNotFound {
			return nil, status.Errorf(codes.NotFound, "conv %q not found", req.GetConv())
		}
		return nil, status.Errorf(codes.Internal, "get conv: %v", err)
	}
	return &adminv1.GetConvResponse{
		ConvId:         c.ConvID,
		State:          int32(c.State),
		OwnerUid:       c.OwnerUID,
		CreatedTs:      c.CreatedTs,
		CurrentMembers: c.CurrentMembers,
		LastSeq:        c.LastSeq,
	}, nil
}

// roleToProto 与 conv 包的映射同构(库里 0=成员 1=管理员 2=群主,
// proto 从 1 起)。常量引 conv 包的公开定义,值不在这边重复 ——
// 只映射函数本体是私有的,复制一份比把 conv 内部函数改公开便宜,
// 但枚举值变了 conv 包自己的编译会知道,admin 侧跟着常量走不会错。
func roleToProto(r int16) convv1.ConvRole {
	switch r {
	case conv.RoleOwner:
		return convv1.ConvRole_CONV_ROLE_OWNER
	case conv.RoleAdmin:
		return convv1.ConvRole_CONV_ROLE_ADMIN
	case conv.RoleMember:
		return convv1.ConvRole_CONV_ROLE_MEMBER
	default:
		return convv1.ConvRole_CONV_ROLE_UNSPECIFIED
	}
}
