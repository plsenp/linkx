package conv

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/conv/convgen"
)

// Store 是会话状态的 PG 实现。
//
// 所有变更都走这里,不允许别处直接 UPDATE:校验读到的状态和变更提交的
// 状态必须来自同一个来源,否则「退群后还能发消息」这类问题只能靠线上发现。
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
	row, err := s.q.LoadMemberView(ctx, convgen.LoadMemberViewParams{ConvID: convID, Uid: uid})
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

// Banned 判断用户在 nowMS 这个时刻是否处于封禁中。
// 已过期的记录留在表里作为历史,查询条件带时间,所以不需要清理任务。
func (s *Store) Banned(ctx context.Context, uid int64, nowMS int64) (bool, error) {
	banned, err := s.q.IsBanned(ctx, convgen.IsBannedParams{Uid: uid, NowMs: nowMS})
	if err != nil {
		return false, fmt.Errorf("conv: check ban %d: %w", uid, err)
	}
	return banned, nil
}

// ---- 写 ----

// CreateConv 建群,并把 owner 加为群主。
//
// 两步在同一个事务里:群建好但群主不在群里,校验会读出一个「群存在但
// 我不是成员」的状态,owner 发的第一条消息就被拒。
func (s *Store) CreateConv(ctx context.Context, convID string, ownerUID int64) error {
	now := time.Now().UnixMilli()
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("conv: begin create %s: %w", convID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	q := s.q.WithTx(tx)
	n, err := q.CreateConv(ctx, convgen.CreateConvParams{
		ConvID:    convID,
		OwnerUid:  ownerUID,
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
	return tx.Commit(ctx)
}

// DissolveConv 解散会话。返回 false 表示会话本来就不存在或已解散。
func (s *Store) DissolveConv(ctx context.Context, convID string) (bool, error) {
	n, err := s.q.DissolveConv(ctx, convID)
	if err != nil {
		return false, fmt.Errorf("conv: dissolve %s: %w", convID, err)
	}
	return n > 0, nil
}

// AddMember 把用户加入会话。重复调用是幂等的,并且会清掉之前的禁言状态:
// 禁言是针对「在群期间」的惩罚,不该被新一次加入继承。
//
// 不检查会话是否存在:那是调用方(会话服务)的业务判断,这里只做状态写入。
func (s *Store) AddMember(ctx context.Context, convID string, uid int64, role int16) error {
	if err := s.q.AddMember(ctx, convgen.AddMemberParams{
		ConvID:   convID,
		Uid:      uid,
		Role:     role,
		JoinedTs: time.Now().UnixMilli(),
	}); err != nil {
		return fmt.Errorf("conv: add member %d to %s: %w", uid, convID, err)
	}
	return nil
}

// RemoveMember 把成员标记为退群(kicked=false)或被踢(kicked=true)。
// 返回 false 表示该用户本来就不在群里。
//
// 不删行:保留审计痕迹,也让「进过群但已经不在」和「从没进过」可以区分。
func (s *Store) RemoveMember(ctx context.Context, convID string, uid int64, kicked bool) (bool, error) {
	state := MemberLeft
	if kicked {
		state = MemberKicked
	}
	n, err := s.q.RemoveMember(ctx, convgen.RemoveMemberParams{
		ConvID: convID,
		Uid:    uid,
		State:  state,
	})
	if err != nil {
		return false, fmt.Errorf("conv: remove member %d from %s: %w", uid, convID, err)
	}
	return n > 0, nil
}

// SetMute 把成员禁言到 until。传零值时间表示解禁。
// 返回 false 表示该用户不在群里(禁言一个已退群的人没有意义)。
func (s *Store) SetMute(ctx context.Context, convID string, uid int64, until time.Time) (bool, error) {
	var ms int64
	if !until.IsZero() {
		ms = until.UnixMilli()
	}
	n, err := s.q.SetMute(ctx, convgen.SetMuteParams{
		ConvID:  convID,
		Uid:     uid,
		UntilTs: ms,
	})
	if err != nil {
		return false, fmt.Errorf("conv: mute %d in %s: %w", uid, convID, err)
	}
	return n > 0, nil
}

// Ban 封禁用户,对所有会话生效。until 为零值表示永久。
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
