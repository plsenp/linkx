package read

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/internal/read/readgen"
)

// Store 是已读位置的存储。它是唯一直接碰 conv_read 的地方。
//
// 不做缓存:已读位置的写入频率是"用户看消息的频率"(一个人最多每秒几次),
// 不是消息频率。1 万 DAU × 每天 10 次 = 10 万写/天,PG 完全扛得住。
// 加一层 Redis 会引入"缓存与库不一致时信谁"的问题,而那个问题的代价
// 远高于它省下的那点延迟。
type Store struct {
	q    *readgen.Queries
	pool *pgxpool.Pool
	now  func() time.Time
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{q: readgen.New(pool), pool: pool, now: time.Now}
}

// MarkRead 把已读位置推进到 seq,并返回落库后的真实值。
//
// 只有一条规则:**只前进,不后退**(见 queries/read.sql 的 GREATEST)。
//
// **不做「不能超过会话最大 seq」的 clamp**,尽管那看起来很稳妥。原因是
// conv_seq 由定序器的周期快照写入(默认 4 秒一次),不是每条消息同步落库:
// 刚发的消息在 conv_seq 里还看不到。此时 clamp 会把一个完全正确的上报
// 归零 —— 而那个零不会自己恢复,用户的未读数就永久多了几条。这不是理论
// 风险,每个新会话的头几秒都会中招。
//
// clamp 原本要防的两件事都不成立:
//
//   - 「未读数变负数」→ ListDialogs 用 GREATEST(..., 0) 兜住了。
//   - 「预支还没产生的消息」→ 客户端只有收到推送才知道 seq,编一个大值
//     只会让它自己看不到未读。那是自伤,不是攻击。
func (s *Store) MarkRead(ctx context.Context, convID string, uid int64, seq int64) (State, error) {
	if seq < 0 {
		seq = 0
	}
	r, err := s.q.MarkRead(ctx, readgen.MarkReadParams{
		ConvID:    convID,
		Uid:       uid,
		LastSeq:   seq,
		UpdatedTs: s.now().UnixMilli(),
	})
	if err != nil {
		return State{}, fmt.Errorf("read: mark %s/%d: %w", convID, uid, err)
	}
	return State{Conv: r.ConvID, UID: r.Uid, LastSeq: r.LastSeq, UpdatedTS: r.UpdatedTs}, nil
}

// GetReads 取一组用户在同一会话里的已读位置。
//
// 没有记录的 uid 不会出现在结果里 —— 调用方应当把它理解成"没读过",
// 而不是"查不到"。补一条 0 值的记录没有意义:它会在下次 MarkRead 之前
// 一直存在,而"0 和不存在"在语义上完全一样。
func (s *Store) GetReads(ctx context.Context, convID string, uids []int64) ([]State, error) {
	if len(uids) == 0 {
		return nil, nil
	}
	rows, err := s.q.GetReads(ctx, readgen.GetReadsParams{ConvID: convID, Uids: uids})
	if err != nil {
		return nil, fmt.Errorf("read: get %s: %w", convID, err)
	}
	out := make([]State, 0, len(rows))
	for _, r := range rows {
		out = append(out, State{Conv: r.ConvID, UID: r.Uid, LastSeq: r.LastSeq, UpdatedTS: r.UpdatedTs})
	}
	return out, nil
}

// ListDialogs 返回用户当前在群的所有会话与未读数。
//
// 只返回群:单聊没有 conv_member 行,也就无从枚举(见包注释第 3 条)。
func (s *Store) ListDialogs(ctx context.Context, uid int64, afterConv string, limit int32) ([]Dialog, error) {
	rows, err := s.q.ListDialogs(ctx, readgen.ListDialogsParams{
		Uid:       uid,
		AfterConv: afterConv,
		RowLimit:  limit,
	})
	if err != nil {
		return nil, fmt.Errorf("read: list dialogs %d: %w", uid, err)
	}
	out := make([]Dialog, 0, len(rows))
	for _, r := range rows {
		out = append(out, Dialog{
			Conv:        r.ConvID,
			Name:        r.Name,
			Avatar:      r.Avatar,
			MemberCount: r.MemberCount,
			OwnerUID:    r.OwnerUid,
			LastSeq:     r.LastSeq,
			LastReadSeq: r.LastReadSeq,
			Unread:      r.Unread,
		})
	}
	return out, nil
}
