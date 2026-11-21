package archive

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"
)

// OlderState 回答「比某个 seq 更早的那一段在哪」。
//
// 零值是 none:调用方查不到任何信息时,「没有更早的」是唯一安全的缺省 ——
// 反过来(默认 archived 或 expired)会让客户端去建一个必然返回空的任务,
// 或者显示一个假的「历史已过期」。
type OlderState int16

const (
	// OlderNone 表示没有更早的了。
	OlderNone OlderState = 0
	// OlderArchived 表示有更早的,在对象存储里。
	OlderArchived OlderState = 1
	// OlderExpired 表示有过更早的,但已超过保留期被删除。
	OlderExpired OlderState = 2
)

func (s OlderState) String() string {
	switch s {
	case OlderArchived:
		return "archived"
	case OlderExpired:
		return "expired"
	default:
		return "none"
	}
}

// Index 是冷索引的只读视图。热表读完之后,服务层用它回答「还有没有、
// 在哪」。
//
// 只读:写索引是 Writer 的事,和归档事务绑在一起。让读路径拥有写能力
// 只会诱导出「读的时候顺手修一下」这种跨事务的修改。
type Index struct {
	pool *pgxpool.Pool
}

func NewIndex(pool *pgxpool.Pool) *Index { return &Index{pool: pool} }

// Older 判断 seq 严格小于 beforeSeq 的那一段在哪。
//
// 一次往返拿两个值:活对象目录里有没有覆盖段,以及清理水位到哪。分成两次
// 查询的话,两次之间正好发生一次归档提交,就会得到「没有活对象」+「没有
// 水位」的错误结论,客户端于是停止翻页 —— 而那批数据刚刚才进对象存储。
func (i *Index) Older(ctx context.Context, convID string, beforeSeq int64) (OlderState, error) {
	if beforeSeq <= 1 {
		// seq 从 1 开始。没有比 1 更早的。
		return OlderNone, nil
	}
	var hasObject bool
	var floor int64
	err := i.pool.QueryRow(ctx, `
		SELECT
			EXISTS(SELECT 1 FROM conv_msg_cold_index WHERE conv_id = $1 AND from_seq < $2),
			COALESCE((SELECT purged_before_seq FROM conv_msg_cold_floor WHERE conv_id = $1), 0)`,
		convID, beforeSeq).Scan(&hasObject, &floor)
	if err != nil {
		return OlderNone, fmt.Errorf("archive: 判断冷区状态: %w", err)
	}
	// 顺序不能反:有活对象就一定是 ARCHIVED,哪怕同一个会话里更老的部分
	// 已经被清理过。先答「还能给你」,再答「给不了了」。
	if hasObject {
		return OlderArchived, nil
	}
	if floor > 0 {
		return OlderExpired, nil
	}
	return OlderNone, nil
}
