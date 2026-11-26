package conv

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"time"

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
// EventPusher 是 Service 需要的「立刻把事件推进 raw」的能力。*Relay 满足它。
//
// 为什么 Service 依赖它而不是直接用 Deliverer:投递一条记录要做三件事
// —— 解 payload、派生 cmid、标记 sent。这三件事已经在 Relay 里了,
// 复制一份等于让「怎么投」有两个实现。
type EventPusher interface {
	DeliverPending(ctx context.Context, convID string) int
}

type Service struct {
	convv1.UnimplementedConvServiceServer

	st         *Store
	pusher     EventPusher
	syncBudget time.Duration
	log        *slog.Logger
}

type ServiceConfig struct {
	Store *Store
	// Pusher 让状态变更在返回前把事件同步推进 raw。为 nil 时退化为纯异步
	// (只靠定时扫描),时间线上事件可能晚于其后发生的用户消息。
	Pusher EventPusher
	// SyncTimeout 是单次同步投递的时限,默认 2s。
	// 它不设成「跟 RPC 一样长」:投递失败有 relay 兜底,不值得让管理接口
	// 挂在一个卡住的 Kafka 上。
	SyncTimeout time.Duration
	Logger      *slog.Logger
}

func NewService(cfg ServiceConfig) *Service {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.SyncTimeout <= 0 {
		cfg.SyncTimeout = 2 * time.Second
	}
	return &Service{
		st:         cfg.Store,
		pusher:     cfg.Pusher,
		syncBudget: cfg.SyncTimeout,
		log:        cfg.Logger,
	}
}

// pushEvents 把该会话所有未投递的事件立刻推到 raw。
//
// 失败不影响操作结果:状态已经提交,回滚不了。失败的记录留在 outbox,
// 由定时扫描兜底 —— 同步投递是「消除顺序错位」的优化,不是投递的保证。
// 换句话说,调用方看到成功只意味着状态变了,不意味着事件已经进了 raw。
//
// ctx 用 WithoutCancel:调用方断开连接不该让事件晚发。真正的时限由
// syncBudget 单独给,否则一个卡住的 Kafka 会把管理接口的 RPC 一起挂住。
func (s *Service) pushEvents(ctx context.Context, convID string) {
	if s.pusher == nil {
		return
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.syncBudget)
	defer cancel()
	if n := s.pusher.DeliverPending(dctx, convID); n > 0 {
		s.log.Debug("conv events pushed synchronously", "conv", convID, "events", n)
	}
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

	// 群名允许空串:老调用方建群不带名字,客户端显示「群聊」兜底。
	if err := s.st.CreateConv(ctx, convID, req.GetName(), req.GetOwnerUid()); err != nil {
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
	s.pushEvents(ctx, convID)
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
	// 幂等命中(本来就在群里)时这里什么都不会投:Store 没写事件,
	// DeliverPending 只会捞到别的积压。不值得为省这一次查询去改签名。
	s.pushEvents(ctx, convID)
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
		// 群主退群会让群失去所有者,群主想退群只能先转让或解散。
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
	s.pushEvents(ctx, convID)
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
	s.pushEvents(ctx, convID)
	return &convv1.MuteMemberResponse{}, nil
}

// SetRole 设置或撤销管理员。
//
// 只有群主能调:管理员之间是同级,不能互相授予或撤销 —— 否则一个管理员
// 可以把另一个降级,群里的权力结构会变成先下手为强。
func (s *Service) SetRole(ctx context.Context, req *convv1.SetRoleRequest) (*convv1.SetRoleResponse, error) {
	convID, actor, uid := req.GetConvId(), req.GetActorUid(), req.GetUid()
	if convID == "" || actor <= 0 || uid <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id, actor_uid and uid are required")
	}

	role, ok := roleFromProto(req.GetRole())
	if !ok {
		return nil, status.Error(codes.InvalidArgument, "role is required")
	}
	if role == RoleOwner {
		// 设群主要同时降一个人,是原子的两步,只能走 TransferOwner。
		return nil, status.Error(codes.InvalidArgument,
			"cannot set OWNER here: use TransferOwner, which demotes the current owner atomically")
	}

	av, err := s.st.LoadMemberView(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("load actor", err)
	}
	if av.ConvState != ConvNormal {
		return nil, status.Error(codes.FailedPrecondition, "conversation is dissolved")
	}
	if !av.Active() || av.Role != RoleOwner {
		return nil, status.Error(codes.PermissionDenied, "only the owner can change roles")
	}

	tv, err := s.st.LoadMemberView(ctx, convID, uid)
	if err != nil {
		return nil, mapStoreErr("load target", err)
	}
	if !tv.Active() {
		return nil, status.Error(codes.FailedPrecondition, "target is not a member of this conversation")
	}
	if tv.Role == RoleOwner {
		return nil, status.Error(codes.FailedPrecondition,
			"cannot change the owner's role: use TransferOwner")
	}

	// 角色没变时 Store 返回 false,不写事件。对调用方仍然是成功。
	changed, err := s.st.SetRole(ctx, convID, actor, uid, role)
	if err != nil {
		return nil, mapStoreErr("set role", err)
	}
	if changed {
		s.pushEvents(ctx, convID)
	}
	return &convv1.SetRoleResponse{}, nil
}

// TransferOwner 把群主转给另一个成员。原群主降为普通成员。
func (s *Service) TransferOwner(ctx context.Context, req *convv1.TransferOwnerRequest) (*convv1.TransferOwnerResponse, error) {
	convID, actor, uid := req.GetConvId(), req.GetActorUid(), req.GetUid()
	if convID == "" || actor <= 0 || uid <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id, actor_uid and uid are required")
	}
	if actor == uid {
		return nil, status.Error(codes.InvalidArgument, "cannot transfer ownership to yourself")
	}

	av, err := s.st.LoadMemberView(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("load actor", err)
	}
	if av.ConvState != ConvNormal {
		return nil, status.Error(codes.FailedPrecondition, "conversation is dissolved")
	}
	// 只有群主能转让。管理员不能:那等于让他自己决定谁来当群主。
	if !av.Active() || av.Role != RoleOwner {
		return nil, status.Error(codes.PermissionDenied, "only the owner can transfer ownership")
	}

	tv, err := s.st.LoadMemberView(ctx, convID, uid)
	if err != nil {
		return nil, mapStoreErr("load target", err)
	}
	if !tv.Active() {
		return nil, status.Error(codes.FailedPrecondition, "target is not a member of this conversation")
	}

	if err := s.st.TransferOwner(ctx, convID, actor, uid); err != nil {
		return nil, mapStoreErr("transfer owner", err)
	}
	s.pushEvents(ctx, convID)
	return &convv1.TransferOwnerResponse{}, nil
}

// UpdateConvInfo 改群名/头像/公告。群主和管理员都能改。
//
// 部分更新:proto 里三个字段是 optional,没传 = 这个字段不动,传空串 = 清空
// (比如撤掉公告)。不能用「空串表示不改」,那会让清空公告无法表达。
//
// 不发 conv_event。现有 ConvEventType 没有「群资料变更」这一类,协议冻结、
// 不能新增枚举值;借 MEMBER_ROLE_CHANGED 之类的近似类型去发,客户端会渲染
// 成一条错误的系统通知(「X 成为了管理员」)。资料不是消息 —— 没有 seq、
// 不进时间线,也就不该在时间线上留一条假事件。客户端靠下一次 ListDialogs
// 拿到新的群名/头像(那次 join 已经把 conv.name/avatar 带出来了)。
func (s *Service) UpdateConvInfo(ctx context.Context, req *convv1.UpdateConvInfoRequest) (*convv1.UpdateConvInfoResponse, error) {
	convID, actor := req.GetConvId(), req.GetActorUid()
	if convID == "" || actor <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id and actor_uid are required")
	}
	if req.Name == nil && req.Avatar == nil && req.Announcement == nil {
		return nil, status.Error(codes.InvalidArgument,
			"at least one of name, avatar or announcement is required")
	}

	av, err := s.st.LoadMemberView(ctx, convID, actor)
	if err != nil {
		return nil, mapStoreErr("load actor", err)
	}
	if av.ConvState != ConvNormal {
		return nil, status.Error(codes.FailedPrecondition, "conversation is dissolved")
	}
	// 与 MuteMember / AddMember 同一套判定:管理员和群主能改,普通成员不能。
	if !av.Active() || roleRank(av.Role) < roleRank(RoleAdmin) {
		return nil, status.Error(codes.PermissionDenied, "only admins can update conversation info")
	}

	changed, err := s.st.UpdateConvInfo(ctx, convID, req.Name, req.Avatar, req.Announcement)
	if err != nil {
		return nil, mapStoreErr("update conv info", err)
	}
	if !changed {
		// 状态检查与写入之间群被解散了。没有事件可推,直接报终态。
		return nil, status.Error(codes.FailedPrecondition, "conversation is dissolved")
	}
	return &convv1.UpdateConvInfoResponse{}, nil
}

// ListMembers 列出群成员与群资料。
//
// 权限:actor 必须当前在群。不在群里的人不该看到成员列表 —— 退群等于放弃
// 这个会话的可见性,与 Store.CanAccess 的判定一致。
//
// include_left 是管理视角,返回已退群/被踢的行。这里不额外要求管理员:
// 返回的字段都是客户端展示用的(uid/角色/禁言/入群时间),没有敏感信息;
// 需要完整审计视图的调用方走 admin.ListMembers。
func (s *Service) ListMembers(ctx context.Context, req *convv1.ListMembersRequest) (*convv1.ListMembersResponse, error) {
	convID, actor := req.GetConvId(), req.GetActorUid()
	if convID == "" || actor <= 0 {
		return nil, status.Error(codes.InvalidArgument, "conv_id and actor_uid are required")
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

	info, err := s.st.ConvInfo(ctx, convID)
	if err != nil {
		return nil, mapStoreErr("load conv info", err)
	}
	members, err := s.st.ListMembers(ctx, convID, req.GetIncludeLeft())
	if err != nil {
		return nil, mapStoreErr("list members", err)
	}

	out := make([]*convv1.ConvMember, 0, len(members))
	for _, m := range members {
		out = append(out, &convv1.ConvMember{
			Uid:        m.UID,
			Role:       roleToProto(m.Role),
			State:      int32(m.State),
			MutedUntil: m.MutedUntil,
			JoinedMs:   m.JoinedTS,
		})
	}
	return &convv1.ListMembersResponse{
		Members: out,
		Info: &convv1.ConvInfo{
			ConvId:       info.ConvID,
			Name:         info.Name,
			Avatar:       info.Avatar,
			Announcement: info.Announcement,
			OwnerUid:     info.OwnerUID,
			MemberCount:  info.MemberCount,
			CreatedMs:    info.CreatedTS,
		},
	}, nil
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
	case errors.Is(err, ErrNotOwner):
		return status.Error(codes.PermissionDenied, "actor is not the owner")
	default:
		return status.Errorf(codes.Unavailable, "%s: %v", op, err)
	}
}
