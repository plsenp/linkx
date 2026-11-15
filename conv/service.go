package conv

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// Service 实现 ConvService:权限判定 + 状态写入。
//
// 权限在 Service 而不在 Store:Store 只管「状态怎么写」,不知道
// 「谁有资格写」。把它拆开之后,Store 的每个方法都是无条件的状态操作,
// 测试可以直接构造任意前置状态。
//
// 代价是权限检查与写入不在同一个事务,有一个很小的 TOCTOU 窗口:
// 检查完 actor 是管理员、写之前他被降级了。管理操作是低频的,
// 而且角色本身也没几个接口能改 —— 接受这个窗口,不为此加行锁。
type Service struct {
	convv1.UnimplementedConvServiceServer

	st  *Store
	log *slog.Logger
}

type ServiceConfig struct {
	Store  *Store
	Logger *slog.Logger
}

func NewService(cfg ServiceConfig) *Service {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{st: cfg.Store, log: cfg.Logger}
}

// roleRank 让「能不能操作对方」简化成一次比较:
// 严格大于才能操作,同级和更高级都不行。
func roleRank(r int16) int {
	switch r {
	case RoleOwner:
		return 3
	case RoleAdmin:
		return 2
	case RoleMember:
		return 1
	default:
		return 0
	}
}

func (s *Service) CreateConv(ctx context.Context, req *convv1.CreateConvRequest) (*convv1.CreateConvResponse, error) {
	convID := req.GetConvId()
	if convID == "" {
		return nil, status.Error(codes.InvalidArgument, "conv_id is required")
	}
	if req.GetOwnerUid() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "owner_uid must be positive")
	}
	// 群 id 用 p: 前缀会被投递路径当成单聊,于是绕过全部成员校验。
	// 这个错误在创建时挡住,比在发送时才发现便宜得多。
	if strings.HasPrefix(convID, PairPrefix) {
		return nil, status.Errorf(codes.InvalidArgument,
			"conv_id must not start with %q: it would be parsed as a pair conversation", PairPrefix)
	}

	if err := s.st.CreateConv(ctx, convID, req.GetOwnerUid()); err != nil {
		return nil, mapStoreErr("create conv", err)
	}
	return &convv1.CreateConvResponse{}, nil
}

func (s *Service) DissolveConv(ctx context.Context, req *convv1.DissolveConvRequest) (*convv1.DissolveConvResponse, error) {
	convID, actor := req.GetConvId(), req.GetActorUid()
	if convID == "" || actor <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id and actor_uid are required")
	}

	v, err := s.st.LoadMemberView(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("load conv", err)
	}
	if v.ConvState != ConvNormal {
		return nil, status.Error(codes.FailedPrecondition, "conversation is already dissolved")
	}
	// 解散是不可逆的,只给群主。管理员能踢人但不能把群抹掉。
	if !v.Active() || v.Role != RoleOwner {
		return nil, status.Error(codes.PermissionDenied, "only the owner can dissolve the conversation")
	}

	changed, err := s.st.DissolveConv(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("dissolve conv", err)
	}
	if !changed {
		return nil, status.Error(codes.FailedPrecondition, "conversation is already dissolved")
	}
	return &convv1.DissolveConvResponse{}, nil
}

func (s *Service) AddMember(ctx context.Context, req *convv1.AddMemberRequest) (*convv1.AddMemberResponse, error) {
	convID, actor, uid := req.GetConvId(), req.GetActorUid(), req.GetUid()
	if convID == "" || actor <= 0 || uid <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id, actor_uid and uid are required")
	}

	av, err := s.st.LoadMemberView(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("load actor", err)
	}
	if av.ConvState != ConvNormal {
		return nil, status.Error(codes.FailedPrecondition, "conversation is dissolved")
	}
	if !av.Active() || roleRank(av.Role) < roleRank(RoleAdmin) {
		return nil, status.Error(codes.PermissionDenied, "only admins can add members")
	}

	// 已在群里时 Store 幂等返回,不重复写事件。
	if err := s.st.AddMember(ctx, convID, actor, uid); err != nil {
		return nil, mapStoreErr("add member", err)
	}
	return &convv1.AddMemberResponse{}, nil
}

// RemoveMember 一个接口两种语义:actor == uid 是主动退群,否则是踢人。
//
// 拆成两个 RPC 会让「退群」和「被踢」在协议层就分叉,但它们写的是同一行、
// 走的是同一套权限判断的一半 —— 合在一起,权限逻辑只有一处。
func (s *Service) RemoveMember(ctx context.Context, req *convv1.RemoveMemberRequest) (*convv1.RemoveMemberResponse, error) {
	convID, actor, uid := req.GetConvId(), req.GetActorUid(), req.GetUid()
	if convID == "" || actor <= 0 || uid <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id, actor_uid and uid are required")
	}

	av, err := s.st.LoadMemberView(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("load actor", err)
	}
	if av.ConvState != ConvNormal {
		return nil, status.Error(codes.FailedPrecondition, "conversation is dissolved")
	}
	if !av.Active() {
		return nil, status.Error(codes.PermissionDenied, "you are not a member of this conversation")
	}

	self := actor == uid
	if self {
		// 群主退群会让群失去所有者,而「转让群主」还没实现。
		// 与其留下一个无法管理的群,不如在这里挡住。
		if av.Role == RoleOwner {
			return nil, status.Error(codes.FailedPrecondition,
				"owner cannot leave: transfer ownership or dissolve the conversation")
		}
	} else {
		tv, err := s.st.LoadMemberView(ctx, convID, uid)
		if err != nil {
			return nil, mapStoreErr("load target", err)
		}
		if !tv.Active() {
			return nil, status.Error(codes.FailedPrecondition, "target is not a member of this conversation")
		}
		// 严格大于:管理员踢不动管理员,也没人能踢群主。
		if roleRank(av.Role) <= roleRank(tv.Role) {
			return nil, status.Error(codes.PermissionDenied, "insufficient role to remove this member")
		}
	}

	changed, err := s.st.RemoveMember(ctx, convID, actor, uid, !self)
	if err != nil {
		return nil, mapStoreErr("remove member", err)
	}
	if !changed {
		return nil, status.Error(codes.FailedPrecondition, "target is not a member of this conversation")
	}
	return &convv1.RemoveMemberResponse{}, nil
}

func (s *Service) MuteMember(ctx context.Context, req *convv1.MuteMemberRequest) (*convv1.MuteMemberResponse, error) {
	convID, actor, uid := req.GetConvId(), req.GetActorUid(), req.GetUid()
	if convID == "" || actor <= 0 || uid <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id, actor_uid and uid are required")
	}
	if req.GetUntilMs() < 0 {
		return nil, status.Error(codes.InvalidArgument, "until_ms must not be negative")
	}

	av, err := s.st.LoadMemberView(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("load actor", err)
	}
	if av.ConvState != ConvNormal {
		return nil, status.Error(codes.FailedPrecondition, "conversation is dissolved")
	}
	if !av.Active() || roleRank(av.Role) < roleRank(RoleAdmin) {
		return nil, status.Error(codes.PermissionDenied, "only admins can mute members")
	}

	tv, err := s.st.LoadMemberView(ctx, convID, uid)
	if err != nil {
		return nil, mapStoreErr("load target", err)
	}
	if !tv.Active() {
		return nil, status.Error(codes.FailedPrecondition, "target is not a member of this conversation")
	}
	if roleRank(av.Role) <= roleRank(tv.Role) {
		return nil, status.Error(codes.PermissionDenied, "insufficient role to mute this member")
	}

	var changed bool
	if req.GetUntilMs() == 0 {
		changed, err = s.st.SetMute(ctx, convID, actor, uid, zeroTime, req.GetReason())
	} else {
		changed, err = s.st.SetMute(ctx, convID, actor, uid, msTime(req.GetUntilMs()), req.GetReason())
	}
	if err != nil {
		return nil, mapStoreErr("mute member", err)
	}
	if !changed {
		return nil, status.Error(codes.FailedPrecondition, "target is not a member of this conversation")
	}
	return &convv1.MuteMemberResponse{}, nil
}

func (s *Service) BanUser(ctx context.Context, req *convv1.BanUserRequest) (*convv1.BanUserResponse, error) {
	if req.GetUid() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "uid must be positive")
	}
	if req.GetUntilMs() < 0 {
		return nil, status.Error(codes.InvalidArgument, "until_ms must not be negative")
	}
	until := zeroTime
	if req.GetUntilMs() > 0 {
		until = msTime(req.GetUntilMs())
	}
	if err := s.st.Ban(ctx, req.GetUid(), until, req.GetReason()); err != nil {
		return nil, mapStoreErr("ban user", err)
	}
	return &convv1.BanUserResponse{}, nil
}

func (s *Service) UnbanUser(ctx context.Context, req *convv1.UnbanUserRequest) (*convv1.UnbanUserResponse, error) {
	if req.GetUid() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "uid must be positive")
	}
	if _, err := s.st.Unban(ctx, req.GetUid()); err != nil {
		return nil, mapStoreErr("unban user", err)
	}
	return &convv1.UnbanUserResponse{}, nil
}

// mapStoreErr 把 Store 的哨兵错误翻译成 gRPC status。
//
// 关键的一条:认不出来的错误一律 Unavailable。那是「不知道有没有写成功」,
// 调用方重试是安全的(所有写方法都幂等);如果把数据库故障报成
// FailedPrecondition,调用方会当终态处理,状态变更就真的丢了。
func mapStoreErr(op string, err error) error {
	switch {
	case errors.Is(err, ErrConvNotFound):
		return status.Error(codes.NotFound, "conversation not found")
	case errors.Is(err, ErrConvGone):
		return status.Error(codes.FailedPrecondition, "conversation is dissolved")
	case errors.Is(err, ErrConvExists):
		return status.Error(codes.AlreadyExists, "conversation already exists")
	case errors.Is(err, ErrNotActive):
		return status.Error(codes.FailedPrecondition, "user is not an active member")
	default:
		return status.Errorf(codes.Unavailable, "%s: %v", op, err)
	}
}
