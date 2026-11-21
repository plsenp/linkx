// Package admin 是管理后台的只读查询层:跨会话消息检索、成员与会话
// 反查。目标是让后台不用直连 PG。
//
// 与业务包(conv/history/read)的区别:这里没有用户级 access 校验 ——
// 「能看到什么」由持有管理密钥这个事实决定,不由会话成员关系决定。
// 校验只有一处:AdminServer 的 token 拦截器(auth.go)。SQL 层不做
// 第二次鉴权,也不该做:每个方法都做一遍成员判断等于把后台退化为
// 普通用户。
package admin

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrNotFound 会话不存在。HTTP 语义上的 404,gRPC 映射 NotFound。
var ErrNotFound = errors.New("admin: conv not found")

// MsgFilter 是 SearchMessages 的过滤条件。至少一项非零;
// 全零由 service 层拒绝 —— store 只负责执行,不做策略。
type MsgFilter struct {
	Conv   string
	Sender int64
	TsFrom int64
	TsTo   int64 // 0 = 不限
	Kind   string
}

// Cursor 是 keyset 翻页位点:上一页最后一条的 (ts, conv, seq)。
// 零值 = 第一页。
type Cursor struct {
	Ts   int64
	Conv string
	Seq  int64
}

// AdminMsg 与 proto 的 Message 字段一一对应(不引 proto 类型:
// store 层保持纯数据,转换在 service 做,单测不用拉 proto 依赖)。
type AdminMsg struct {
	Conv   string
	Seq    int64
	Sender int64
	Kind   string
	Body   []byte
	Ts     int64
}

// Store 是 admin 查询的 PG 实现。只读:没有任何写方法。
type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// SearchMessages 按 keyset 翻页检索消息。
//
// 行构造器比较 (ts, conv_id, seq) 与索引 conv_msg_ts_conv (ts, conv_id, seq)
// 逐列对齐,PG 能直接走索引 range scan:深翻页不会像 OFFSET 那样越翻越慢,
// 中途插入的新消息也不会导致漏行/重行(OFFSET 的经典问题)。
//
// SQL 是动态拼的,但拼进去的只有「条件存在与否」和「游标方向」,
// 所有值都走参数 —— 没有注入面。conv_id 过滤会命中 HASH 分区裁剪,
// 单会话查询天然只扫 1/64 的分区。
func (s *Store) SearchMessages(ctx context.Context, f MsgFilter, c Cursor, asc bool, limit int) ([]AdminMsg, error) {
	where := "TRUE"
	args := make([]any, 0, 8)

	if f.Conv != "" {
		args = append(args, f.Conv)
		where += fmt.Sprintf(" AND conv_id = $%d", len(args))
	}
	if f.Sender > 0 {
		args = append(args, f.Sender)
		where += fmt.Sprintf(" AND sender = $%d", len(args))
	}
	if f.TsFrom > 0 {
		args = append(args, f.TsFrom)
		where += fmt.Sprintf(" AND ts >= $%d", len(args))
	}
	if f.TsTo > 0 {
		args = append(args, f.TsTo)
		where += fmt.Sprintf(" AND ts < $%d", len(args))
	}
	if f.Kind != "" {
		args = append(args, f.Kind)
		where += fmt.Sprintf(" AND kind = $%d", len(args))
	}

	// 游标条件放在过滤之后,与行构造器比较方向严格一致:
	// DESC 查询按 (ts, conv, seq) 从大到小,下一页是「比上一页末条更小」的行;
	// ASC 相反。ts 相同时 conv/seq 兜底,同一毫秒的消息不会跳过。
	if c.Ts > 0 || c.Conv != "" || c.Seq > 0 {
		args = append(args, c.Ts, c.Conv, c.Seq)
		op := "<"
		if asc {
			op = ">"
		}
		where += fmt.Sprintf(" AND (ts, conv_id, seq) %s ($%d, $%d, $%d)", op, len(args)-2, len(args)-1, len(args))
	}

	order := "DESC"
	if asc {
		order = "ASC"
	}
	args = append(args, limit)
	sql := "SELECT conv_id, seq, sender, kind, body, ts FROM conv_msg WHERE " + where +
		" ORDER BY ts " + order + ", conv_id " + order + ", seq " + order +
		" LIMIT $" + fmt.Sprint(len(args))

	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("admin: search: %w", err)
	}
	defer rows.Close()

	var out []AdminMsg
	for rows.Next() {
		var m AdminMsg
		if err := rows.Scan(&m.Conv, &m.Seq, &m.Sender, &m.Kind, &m.Body, &m.Ts); err != nil {
			return nil, fmt.Errorf("admin: scan msg: %w", err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// AdminMember 与 proto 的 Member 字段一一对应。
type AdminMember struct {
	UID        int64
	Role       int16
	State      int16
	MutedUntil int64
	JoinedTs   int64
}

// ListMembers 会话的全部成员行,含已退群/被踢(state != 1)。
// 后台要的是审计事实,与面向用户的「在群成员」视图不同。
func (s *Store) ListMembers(ctx context.Context, convID string) ([]AdminMember, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT uid, role, state, muted_until, joined_ts
		 FROM conv_member WHERE conv_id = $1 ORDER BY uid`, convID)
	if err != nil {
		return nil, fmt.Errorf("admin: members %s: %w", convID, err)
	}
	defer rows.Close()

	var out []AdminMember
	for rows.Next() {
		var m AdminMember
		if err := rows.Scan(&m.UID, &m.Role, &m.State, &m.MutedUntil, &m.JoinedTs); err != nil {
			return nil, fmt.Errorf("admin: scan member: %w", err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// AdminConvBrief 是反查结果里的一条。
type AdminConvBrief struct {
	ConvID   string
	Role     int16
	JoinedTs int64
}

// ListConvsOfUser 某 uid 当前在群(state=1)的会话。
// WHERE state=1 与部分索引 conv_member_uid_idx 对齐,这是它存在的条件。
func (s *Store) ListConvsOfUser(ctx context.Context, uid int64) ([]AdminConvBrief, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT conv_id, role, joined_ts
		 FROM conv_member WHERE uid = $1 AND state = 1 ORDER BY conv_id`, uid)
	if err != nil {
		return nil, fmt.Errorf("admin: convs of %d: %w", uid, err)
	}
	defer rows.Close()

	var out []AdminConvBrief
	for rows.Next() {
		var b AdminConvBrief
		if err := rows.Scan(&b.ConvID, &b.Role, &b.JoinedTs); err != nil {
			return nil, fmt.Errorf("admin: scan conv: %w", err)
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// AdminConv 是会话元信息。
type AdminConv struct {
	ConvID    string
	State     int16
	OwnerUID  int64
	CreatedTs int64
	// CurrentMembers 只统计 state=1 的行。
	CurrentMembers int64
	// LastSeq 是会话最新序号;0 = conv_seq 里没有行 = 从没有消息。
	LastSeq int64
}

// GetConv 会话元信息 + 成员数 + 最新 seq,一次查询拼齐。
// 会话不存在返回 ErrNotFound —— GetConv 是「这个会话还在不在」的
// 判定点,静默返回空值会让后台分不清「会话不存在」和「会话为空」。
//
// 群主从 conv_member 取:conv 表没有 owner_uid 列(migration 0005
// 删掉了 —— 它和 role=2 是同一份信息的两份拷贝,转让时漏改一处
// 就会出现两个答案)。role=2 且 state=1 是「现在的群主」;
// 部分唯一索引保证最多一行,LIMIT 1 是防御不是补丁。
func (s *Store) GetConv(ctx context.Context, convID string) (AdminConv, error) {
	var c AdminConv
	err := s.pool.QueryRow(ctx,
		`SELECT conv_id, state, created_ts,
		        COALESCE((SELECT uid FROM conv_member
		                  WHERE conv_id = c.conv_id AND role = 2 AND state = 1
		                  LIMIT 1), 0),
		        (SELECT count(*) FROM conv_member WHERE conv_id = c.conv_id AND state = 1),
		        COALESCE((SELECT last_seq FROM conv_seq WHERE conv_id = c.conv_id), 0)
		 FROM conv c WHERE conv_id = $1`, convID).
		Scan(&c.ConvID, &c.State, &c.CreatedTs, &c.OwnerUID, &c.CurrentMembers, &c.LastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return AdminConv{}, ErrNotFound
	}
	if err != nil {
		return AdminConv{}, fmt.Errorf("admin: conv %s: %w", convID, err)
	}
	return c, nil
}
