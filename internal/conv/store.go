package conv

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/conv/convgen"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// Store 是会话状态的 PG 实现。
//
// 所有变更都走这里,不允许别处直接 UPDATE:校验读到的状态和变更提交的
// 状态必须来自同一个来源,否则「退群后还能发消息」这类问题只能靠线上发现。
//
// 每个写方法都在一个事务里做两件事:改状态、写 outbox。少写一样都会出事 ——
// 只改状态会丢通知,只写 outbox 会发出「状态没变」的假通知。
type Store struct {
	pool *pgxpool.Pool
	q    *convgen.Queries
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, q: convgen.New(pool)}
}

// ---- 读 ----

// LoadMemberView 取「会话状态 + 该用户的成员状态」。
// 会话不存在返回 ErrConvNotFound。
func (s *Store) LoadMemberView(ctx context.Context, convID string, uid int64) (MemberView, error) {
	v, err := loadView(ctx, s.q, convID, uid)
	if errors.Is(err, ErrConvNotFound) {
		return MemberView{}, err
	}
	if err != nil {
		return MemberView{}, err
	}
	return v, nil
}

// LoadMemberViewWithBan 是群消息校验的合并查询:一次往返同时得到
// 「会话/成员状态 + 是否封禁」。
//
// 调用方(ingress.Rules)必须让封禁判定优先于成员判定 —— 语义与
// 先调 Banned 再调 LoadMemberView 的两步版本完全一致。
func (s *Store) LoadMemberViewWithBan(ctx context.Context, convID string, uid, nowMS int64) (MemberView, bool, error) {
	row, err := s.q.LoadMemberViewWithBan(ctx, convgen.LoadMemberViewWithBanParams{
		ConvID: convID,
		Uid:    uid,
		NowMs:  nowMS,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return MemberView{}, false, ErrConvNotFound
	}
	if err != nil {
		return MemberView{}, false, fmt.Errorf("conv: load member view with ban %s/%d: %w", convID, uid, err)
	}
	return MemberView{
		ConvState:   row.ConvState,
		MemberState: row.MemberState,
		MutedUntil:  row.MutedUntil,
		Role:        row.Role,
	}, row.Banned, nil
}

// Banned 判断用户在 nowMS 这个时刻是否处于封禁中。
// 已过期的记录留着不删作为历史,查询条件带时间,所以不需要清理任务。
func (s *Store) Banned(ctx context.Context, uid int64, nowMS int64) (bool, error) {
	banned, err := s.q.IsBanned(ctx, convgen.IsBannedParams{Uid: uid, NowMs: nowMS})
	if err != nil {
		return false, fmt.Errorf("conv: check ban %d: %w", uid, err)
	}
	return banned, nil
}

// ActiveMembers 返回当前在群的 uid 列表,按 uid 升序。
//
// 这是推送的收件人集合,与校验读的条件不同:校验关心「他能不能发」
// (在群 + 未被禁言),推送关心「他该不该收」——被禁言的人照样收消息。
//
// 不收群会话以外的类型:单聊不落 conv 表,它的 conv_id 由双方 uid 推导,
// 由调用方自己解析(见 ParsePair)。这里对单聊 id 只会返回空列表。
//
// 大群会返回很长的切片(十万级)。目前不分页:分页要处理「翻页期间成员变了」
// 的问题,而推送对成员集合的实时性要求很松 —— 多收一条少收一条都由客户端
// 拉历史兜底。
func (s *Store) ActiveMembers(ctx context.Context, convID string) ([]int64, error) {
	uids, err := s.q.LoadActiveMembers(ctx, convID)
	if err != nil {
		return nil, fmt.Errorf("conv: load members of %s: %w", convID, err)
	}
	return uids, nil
}

// ConvInfo 取群资料 + 在群人数。会话不存在返回 ErrConvNotFound。
func (s *Store) ConvInfo(ctx context.Context, convID string) (ConvInfo, error) {
	r, err := s.q.LoadConvInfo(ctx, convID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ConvInfo{}, ErrConvNotFound
	}
	if err != nil {
		return ConvInfo{}, fmt.Errorf("conv: load info %s: %w", convID, err)
	}
	return ConvInfo{
		ConvID:       r.ConvID,
		Name:         r.Name,
		Avatar:       r.Avatar,
		Announcement: r.Announcement,
		OwnerUID:     r.OwnerUid,
		MemberCount:  r.MemberCount,
		CreatedTS:    r.CreatedTs,
	}, nil
}

// ListMembers 取群成员。includeLeft=false 只返回在群的人。
//
// 全量返回、不分页:群规模上限还在一万以内,一次拉全比「翻页期间成员变了
// 怎么办」简单。等大群场景真的出现,再按 uid/入群时间加游标。
func (s *Store) ListMembers(ctx context.Context, convID string, includeLeft bool) ([]Member, error) {
	rows, err := s.q.ListMembers(ctx, convgen.ListMembersParams{
		ConvID:      convID,
		IncludeLeft: includeLeft,
	})
	if err != nil {
		return nil, fmt.Errorf("conv: list members of %s: %w", convID, err)
	}
	out := make([]Member, len(rows))
	for i, r := range rows {
		out[i] = Member{
			UID:        r.Uid,
			Role:       r.Role,
			State:      r.State,
			MutedUntil: r.MutedUntil,
			JoinedTS:   r.JoinedTs,
		}
	}
	return out, nil
}

// CanAccess 判断 uid 能否读这个会话的历史。
//
// 单聊不查库:conv_id 里就是双方 uid。群聊要求**当前在群** —— 退群等于
// 放弃这个会话,包括它的历史;允许退群后继续读,「退群」就只剩下不再收到
// 新消息这一层意思了。
//
// 会话不存在返回 (false, nil) 而不是错误:调用方对「不存在」和「不是成员」
// 应该给同一个答复。分开报错等于确认了「这个群存在」,那本身就是信息泄露。
func (s *Store) CanAccess(ctx context.Context, convID string, uid int64) (bool, error) {
	if uid <= 0 {
		return false, nil
	}
	if a, b, ok := ParsePair(convID); ok {
		return uid == a || uid == b, nil
	}
	v, err := s.LoadMemberView(ctx, convID, uid)
	if errors.Is(err, ErrConvNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return v.Active(), nil
}

// ---- 写 ----

// CreateConv 建群,并把 owner 加为群主。
//
// 两步在同一个事务里:建群、加群主。群建好但群主不在群里,校验会读出一个
// 「群存在但我不是成员」的状态,owner 发的第一条消息就被拒。
//
// name 允许空串:老调用方建群不带名字,客户端显示「群聊」兜底。
//
// 不写 CREATED 事件:群刚建时组里只有 owner,没有别人的时间线需要通知,
// 群的存在由会话列表体现。
func (s *Store) CreateConv(ctx context.Context, convID, name string, ownerUID int64) error {
	now := time.Now().UnixMilli()
	return s.inTx(ctx, func(q *convgen.Queries) error {
		n, err := q.CreateConv(ctx, convgen.CreateConvParams{
			ConvID:    convID,
			Name:      name,
			CreatedTs: now,
		})
		if err != nil {
			return fmt.Errorf("conv: create %s: %w", convID, err)
		}
		if n == 0 {
			return ErrConvExists
		}
		if err := q.AddMember(ctx, convgen.AddMemberParams{
			ConvID:   convID,
			Uid:      ownerUID,
			Role:     RoleOwner,
			JoinedTs: now,
		}); err != nil {
			return fmt.Errorf("conv: add owner %d to %s: %w", ownerUID, convID, err)
		}
		return nil
	})
}

// DissolveConv 解散会话。返回 false 表示会话本来就不存在或已解散。
func (s *Store) DissolveConv(ctx context.Context, convID string, actorUID int64) (bool, error) {
	now := time.Now().UnixMilli()
	var changed bool
	err := s.inTx(ctx, func(q *convgen.Queries) error {
		n, err := q.DissolveConv(ctx, convID)
		if err != nil {
			return fmt.Errorf("conv: dissolve %s: %w", convID, err)
		}
		if n == 0 {
			return nil
		}
		changed = true
		return insertEvent(ctx, q, &convv1.ConvEvent{
			Type:      convv1.ConvEventType_CONV_EVENT_TYPE_DISSOLVED,
			ConvId:    convID,
			ActorUid:  actorUID,
			TargetUid: actorUID,
			AtMs:      now,
		})
	})
	return changed, err
}

// AddMember 把用户加入会话,角色固定为普通成员。
//
// 会话不存在返回 ErrConvNotFound,已解散返回 ErrConvGone。
// 已在群里直接返回、不写事件 —— 重复入群不该在时间线上刷出两条「加入群聊」。
//
// 门禁(谁能加人)属于 Service 层:它要读 actor 的角色,和这里的状态写入
// 不是同一件事。
func (s *Store) AddMember(ctx context.Context, convID string, actorUID, uid int64) error {
	now := time.Now().UnixMilli()
	return s.inTx(ctx, func(q *convgen.Queries) error {
		view, err := loadView(ctx, q, convID, uid)
		if err != nil {
			return err
		}
		if view.ConvState != ConvNormal {
			return ErrConvGone
		}
		if view.MemberState == MemberActive {
			return nil // 幂等
		}
		if err := q.AddMember(ctx, convgen.AddMemberParams{
			ConvID:   convID,
			Uid:      uid,
			Role:     RoleMember,
			JoinedTs: now,
		}); err != nil {
			return fmt.Errorf("conv: add member %d to %s: %w", uid, convID, err)
		}
		return insertEvent(ctx, q, &convv1.ConvEvent{
			Type:      convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED,
			ConvId:    convID,
			ActorUid:  actorUID,
			TargetUid: uid,
			AtMs:      now,
		})
	})
}

// RemoveMember 把成员标记为退群(kicked=false)或被踢(kicked=true)。
// 返回 false 表示该用户本来就不在群里。
//
// 不删行:保留审计痕迹,也让「进过群但已经不在」和「从没进过」可以区分。
func (s *Store) RemoveMember(ctx context.Context, convID string, actorUID, uid int64, kicked bool) (bool, error) {
	now := time.Now().UnixMilli()
	state := MemberLeft
	typ := convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_LEFT
	if kicked {
		state = MemberKicked
		typ = convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_KICKED
	}

	var changed bool
	err := s.inTx(ctx, func(q *convgen.Queries) error {
		n, err := q.RemoveMember(ctx, convgen.RemoveMemberParams{
			ConvID: convID,
			Uid:    uid,
			State:  state,
		})
		if err != nil {
			return fmt.Errorf("conv: remove member %d from %s: %w", uid, convID, err)
		}
		if n == 0 {
			return nil
		}
		changed = true
		return insertEvent(ctx, q, &convv1.ConvEvent{
			Type:      typ,
			ConvId:    convID,
			ActorUid:  actorUID,
			TargetUid: uid,
			AtMs:      now,
		})
	})
	return changed, err
}

// SetMute 把成员禁言到 until,零值时间表示解禁。
// 返回 false 表示该用户不在群里(禁言一个已退群的人没有意义)。
func (s *Store) SetMute(ctx context.Context, convID string, actorUID, uid int64, until time.Time, reason string) (bool, error) {
	now := time.Now().UnixMilli()
	var ms int64
	if !until.IsZero() {
		ms = until.UnixMilli()
	}
	typ := convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_MUTED
	if ms == 0 {
		typ = convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_UNMUTED
	}

	var changed bool
	err := s.inTx(ctx, func(q *convgen.Queries) error {
		n, err := q.SetMute(ctx, convgen.SetMuteParams{
			ConvID:  convID,
			Uid:     uid,
			UntilTs: ms,
		})
		if err != nil {
			return fmt.Errorf("conv: mute %d in %s: %w", uid, convID, err)
		}
		if n == 0 {
			return nil
		}
		changed = true
		return insertEvent(ctx, q, &convv1.ConvEvent{
			Type:      typ,
			ConvId:    convID,
			ActorUid:  actorUID,
			TargetUid: uid,
			AtMs:      now,
			UntilMs:   ms,
			Reason:    reason,
		})
	})
	return changed, err
}

// SetRole 设置成员角色。只允许「成员 ↔ 管理员」;群主走 TransferOwner。
//
// 返回 false 表示角色本来就是它 —— 不写事件,时间线上不会出现
// 「X 成为管理员」这种什么都没变的通知。
func (s *Store) SetRole(ctx context.Context, convID string, actorUID, uid int64, role int16) (bool, error) {
	now := time.Now().UnixMilli()
	var changed bool
	err := s.inTx(ctx, func(q *convgen.Queries) error {
		n, err := q.SetMemberRole(ctx, convgen.SetMemberRoleParams{
			Role:   role,
			ConvID: convID,
			Uid:    uid,
		})
		if err != nil {
			return fmt.Errorf("conv: set role %d in %s: %w", uid, convID, err)
		}
		if n == 0 {
			return nil
		}
		changed = true
		return insertEvent(ctx, q, &convv1.ConvEvent{
			Type:      convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_ROLE_CHANGED,
			ConvId:    convID,
			ActorUid:  actorUID,
			TargetUid: uid,
			AtMs:      now,
			Role:      roleToProto(role),
		})
	})
	return changed, err
}

// UpdateConvInfo 部分更新群资料。nil 表示这个字段这次不动。
//
// 不写 outbox:现有的 ConvEventType 没有「群资料变更」这一类,协议冻结、
// 不能新增枚举值;拿 MEMBER_ROLE_CHANGED 之类的近似类型去发,客户端会
// 渲染成一条错误的系统通知。资料变更不是消息(没有 seq、不进时间线),
// 客户端靠下一次 ListDialogs 拿到新名字/头像(见 read.ListDialogs)。
//
// 返回 false 表示会话不存在或已解散。Service 在调用前已经用 LoadMemberView
// 看过状态,这里为 false 只可能是并发解散 —— 由调用方报「群已解散」。
func (s *Store) UpdateConvInfo(ctx context.Context, convID string, name, avatar, announcement *string) (bool, error) {
	n, err := s.q.UpdateConvInfo(ctx, convgen.UpdateConvInfoParams{
		ConvID:       convID,
		Name:         optionalText(name),
		Avatar:       optionalText(avatar),
		Announcement: optionalText(announcement),
	})
	if err != nil {
		return false, fmt.Errorf("conv: update info of %s: %w", convID, err)
	}
	return n > 0, nil
}

// TransferOwner 把群主转给 uid,原群主降为普通成员。
//
// 两步必须在同一个事务里,而且顺序固定:先降后升。库里有「每群最多一个
// 在群群主」的部分唯一索引,反过来的话第二条语句会撞上约束。
//
// 原群主降为成员而不是管理员:多留一个管理员不是转让的语义,新群主需要
// 的话可以自己 SetRole。
func (s *Store) TransferOwner(ctx context.Context, convID string, actorUID, uid int64) error {
	now := time.Now().UnixMilli()
	return s.inTx(ctx, func(q *convgen.Queries) error {
		n, err := q.SetMemberRole(ctx, convgen.SetMemberRoleParams{
			Role:   RoleMember,
			ConvID: convID,
			Uid:    actorUID,
		})
		if err != nil {
			return fmt.Errorf("conv: demote owner %d in %s: %w", actorUID, convID, err)
		}
		if n == 0 {
			// 操作者本来就不是群主(或者是,但不在群)。
			return ErrNotOwner
		}

		n, err = q.SetMemberRole(ctx, convgen.SetMemberRoleParams{
			Role:   RoleOwner,
			ConvID: convID,
			Uid:    uid,
		})
		if err != nil {
			return fmt.Errorf("conv: promote %d in %s: %w", uid, convID, err)
		}
		if n == 0 {
			// 目标不在群,或者已经是群主(不可能,上面刚把它降掉)。
			return ErrNotActive
		}

		return insertEvent(ctx, q, &convv1.ConvEvent{
			Type:      convv1.ConvEventType_CONV_EVENT_TYPE_OWNER_TRANSFERRED,
			ConvId:    convID,
			ActorUid:  actorUID,
			TargetUid: uid,
			AtMs:      now,
			// role 是原群主降级后的角色,客户端据此渲染「X 把群主转给了 Y」。
			Role: roleToProto(RoleMember),
		})
	})
}

// Ban 封禁用户,对所有会话生效。until 为零值表示永久。
//
// 不写 outbox:封禁是系统级操作,不属于任何会话的时间线。用户被封禁后
// 本来就发不了消息,客户端从错误码就知道原因,不需要在群里播报。
func (s *Store) Ban(ctx context.Context, uid int64, until time.Time, reason string) error {
	var ms int64
	if !until.IsZero() {
		ms = until.UnixMilli()
	}
	if err := s.q.BanUser(ctx, convgen.BanUserParams{
		Uid:       uid,
		UntilTs:   ms,
		Reason:    reason,
		CreatedTs: time.Now().UnixMilli(),
	}); err != nil {
		return fmt.Errorf("conv: ban %d: %w", uid, err)
	}
	return nil
}

// Unban 解除封禁。返回 false 表示该用户本来就没有封禁记录。
func (s *Store) Unban(ctx context.Context, uid int64) (bool, error) {
	n, err := s.q.UnbanUser(ctx, uid)
	if err != nil {
		return false, fmt.Errorf("conv: unban %d: %w", uid, err)
	}
	return n > 0, nil
}

// ---- outbox ----

// OutboxRow 是一条待投递或已投递的事件记录。
// 单独定义而不是复用 sqlcgen 的类型,是为了让 relay 不依赖生成代码。
type OutboxRow struct {
	ID        int64
	ConvID    string
	Kind      int16
	Payload   []byte
	CreatedTs int64
	Attempts  int32
	// Seq 是这条事件投递成功时拿到的会话内 seq;0 表示还没有定序过。
	// relay 用它跳过重复 produce(见 relay.deliverOne)。
	Seq int64
}

// LoadUnsentOutbox 取一批待投递的事件,按 id 升序。
func (s *Store) LoadUnsentOutbox(ctx context.Context, batch int32) ([]OutboxRow, error) {
	rows, err := s.q.LoadUnsentOutbox(ctx, convgen.LoadUnsentOutboxParams{
		NowMs: time.Now().UnixMilli(),
		Batch: batch,
	})
	if err != nil {
		return nil, fmt.Errorf("conv: load outbox: %w", err)
	}
	out := make([]OutboxRow, len(rows))
	for i, r := range rows {
		out[i] = OutboxRow{
			ID:        r.ID,
			ConvID:    r.ConvID,
			Kind:      r.Kind,
			Payload:   r.Payload,
			CreatedTs: r.CreatedTs,
			Attempts:  r.Attempts,
			Seq:       r.Seq,
		}
	}
	return out, nil
}

// LoadUnsentOutboxByConv 取某个会话所有待投递的事件,按 id 升序。
// 同步投递用,见 Relay.DeliverPending。
func (s *Store) LoadUnsentOutboxByConv(ctx context.Context, convID string, batch int32) ([]OutboxRow, error) {
	// 补 Seq 映射:CV-02 发现这里漏了。当前 seq 与 sent_ts 同一条 UPDATE
	// 写入,所以 sent_ts=0 的行 seq 恒为 0,relay 的「凭 seq 跳过 produce」
	// 路径实际不可达 —— 但漏映射会让它在未来语义变化时静默失效,补上。
	rows, err := s.q.LoadUnsentOutboxByConv(ctx, convgen.LoadUnsentOutboxByConvParams{
		NowMs:  time.Now().UnixMilli(),
		ConvID: convID,
		Batch:  batch,
	})
	if err != nil {
		return nil, fmt.Errorf("conv: load outbox for %s: %w", convID, err)
	}
	out := make([]OutboxRow, len(rows))
	for i, r := range rows {
		out[i] = OutboxRow{
			ID:        r.ID,
			ConvID:    r.ConvID,
			Kind:      r.Kind,
			Payload:   r.Payload,
			CreatedTs: r.CreatedTs,
			Attempts:  r.Attempts,
			Seq:       r.Seq,
		}
	}
	return out, nil
}

// PendingOutboxCount 返回未投递+未死信的积压量与尝试次数总和,
// 供 outbox_pending / outbox_attempts 指标。
//
// attempts 总和是「重试压力」:积压量不大但 attempts 一直涨,说明同一批
// 记录在反复失败(下游不健康),与「单纯消费滞后」是两种问题。
func (s *Store) PendingOutboxCount(ctx context.Context) (pending, attempts int64, err error) {
	row, err := s.q.CountUnsentOutbox(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("conv: count pending outbox: %w", err)
	}
	return row.Pending, row.Attempts, nil
}

// MarkOutboxSent 标记投递成功,并记下拿到 seq。返回 false 表示它已经被别的实例标记过。
//
// seq 与 sent_ts 在同一个 UPDATE 里写:重投时如果看到 seq > 0,说明这条事件
// 已经进过 raw/拿到过序号,不需要再 produce 一次。
func (s *Store) MarkOutboxSent(ctx context.Context, id int64, sentMS int64, seq int64) (bool, error) {
	n, err := s.q.MarkOutboxSent(ctx, convgen.MarkOutboxSentParams{SentTs: sentMS, Seq: seq, ID: id})
	if err != nil {
		return false, fmt.Errorf("conv: mark outbox sent %d: %w", id, err)
	}
	return n > 0, nil
}

// MarkOutboxFailed 记录一次可重试失败,不动 sent_ts,并安排下次重试时间。
//
// 返回 false 表示这条记录已被别的路径标记(投递成功或已死信),本次失败
// 不该覆盖它的状态。nextAttemptMS 是绝对时间戳(毫秒),由 relay 按指数
// 退避算出。
func (s *Store) MarkOutboxFailed(ctx context.Context, id int64, reason string, nextAttemptMS int64) (bool, error) {
	// 截断:数据库列是 text,但错误信息可能带上整个堆栈或 payload。
	if len(reason) > 512 {
		reason = reason[:512]
	}
	n, err := s.q.MarkOutboxFailed(ctx, convgen.MarkOutboxFailedParams{
		LastError:     reason,
		NextAttemptTs: nextAttemptMS,
		ID:            id,
	})
	if err != nil {
		return false, fmt.Errorf("conv: mark outbox failed %d: %w", id, err)
	}
	return n > 0, nil
}

// MarkOutboxDead 把一条超过重试上限的记录转成死信,不再重试。
//
// 返回 false 表示它已被标记(投递成功/已死信),本次不做处理。
func (s *Store) MarkOutboxDead(ctx context.Context, id int64, reason string, deadMS int64) (bool, error) {
	if len(reason) > 512 {
		reason = reason[:512]
	}
	n, err := s.q.MarkOutboxDead(ctx, convgen.MarkOutboxDeadParams{
		LastError: reason,
		DeadTs:    deadMS,
		ID:        id,
	})
	if err != nil {
		return false, fmt.Errorf("conv: mark outbox dead %d: %w", id, err)
	}
	return n > 0, nil
}

// PruneOutbox 删除已投递且早于 beforeMS 的记录,以及早于 deadBeforeMS 的
// 死信行。死信不删会随失败记录无限增长;保留期是给排查留的窗口。
func (s *Store) PruneOutbox(ctx context.Context, beforeMS, deadBeforeMS int64) (int64, error) {
	n, err := s.q.PruneOutbox(ctx, convgen.PruneOutboxParams{
		BeforeTs:     beforeMS,
		DeadBeforeTs: deadBeforeMS,
	})
	if err != nil {
		return 0, fmt.Errorf("conv: prune outbox: %w", err)
	}
	return n, nil
}

// ---- 内部 ----

// inTx 把一组查询放进一个事务。fn 返回的 error 原样透出(包括哨兵错误),
// 调用方仍然可以用 errors.Is 判断。
func (s *Store) inTx(ctx context.Context, fn func(q *convgen.Queries) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("conv: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := fn(s.q.WithTx(tx)); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// optionalText 把 proto 的 optional 字段(*string)转成 sqlc 的 NULL 语义。
// nil = 这次不改,非 nil 的空串 = 改成空。两者必须能区分,否则清空公告
// 会被当成「没传这个字段」。
func optionalText(s *string) pgtype.Text {
	if s == nil {
		return pgtype.Text{}
	}
	return pgtype.Text{String: *s, Valid: true}
}

// loadView 在事务内读成员状态。会话不存在返回 ErrConvNotFound。
func loadView(ctx context.Context, q *convgen.Queries, convID string, uid int64) (MemberView, error) {
	row, err := q.LoadMemberView(ctx, convgen.LoadMemberViewParams{ConvID: convID, Uid: uid})
	if errors.Is(err, pgx.ErrNoRows) {
		return MemberView{}, ErrConvNotFound
	}
	if err != nil {
		return MemberView{}, fmt.Errorf("conv: load member view %s/%d: %w", convID, uid, err)
	}
	return MemberView{
		ConvState:   row.ConvState,
		MemberState: row.MemberState,
		MutedUntil:  row.MutedUntil,
		Role:        row.Role,
	}, nil
}

// insertEvent 在事务内写一条 outbox。relay 之后把它投到 raw。
//
// payload 在这里就序列化好,而不是让 relay 去解:投递路径只做搬运,
// 不需要知道事件长什么样。
func insertEvent(ctx context.Context, q *convgen.Queries, e *convv1.ConvEvent) error {
	payload, err := proto.Marshal(e)
	if err != nil {
		return fmt.Errorf("conv: marshal event: %w", err)
	}
	if _, err := q.InsertOutbox(ctx, convgen.InsertOutboxParams{
		ConvID:    e.ConvId,
		Kind:      int16(e.Type),
		Payload:   payload,
		CreatedTs: e.AtMs,
	}); err != nil {
		return fmt.Errorf("conv: insert outbox: %w", err)
	}
	return nil
}
