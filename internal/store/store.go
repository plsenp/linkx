// Package store 消费 kafka-seq 并持久化消息历史。
//
// 它是这条链路里唯一写 conv_msg 的地方。seq 由 sequencer 分配,store 只做
// 落库,不重新排序、不补号:如果某个 seq 没到,它就是真的丢了,补一个假的
// 反而会让客户端看到一个从未存在过的消息。
//
// 消费是至少一次的 offset 提交与写入不在一个事务里(一个在 Kafka,
// 一个在 PG)。重复消费靠主键 (conv_id, seq) 去重,不需要额外的幂等表。
package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/internal/seqmsg"
	"github.com/plsenp/linkx/internal/store/msgstore"
)

// Message 是一条已定序的消息。定义在 seqmsg 包 —— pusher 消费同一个 topic、
// 需要同一套字段,两边各定义一份的话 header 约定一改就要改两处。
//
// 别名而不是新类型:store 的调用方(含测试)继续写 store.Message 即可。
type Message = seqmsg.Message

// insertBatchSize 是单条 INSERT 的最大行数。
//
// 上限来自 PostgreSQL 的绑定参数个数(65535)和单条语句的内存占用:
// 8 个数组 × 500 行远低于限制,同时让一条失败只影响 500 条而不是整批。
const insertBatchSize = 500

// Store 是 conv_msg 的 PG 实现。
type Store struct {
	pool *pgxpool.Pool
	q    *msgstore.Queries
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, q: msgstore.New(pool)}
}

// Insert 批量落库,返回实际写入的行数。
//
// 返回值与 len(msgs) 的差值是「重复消费的条数」:重复是正常现象
// (offset 提交失败、rebalance),但如果差值持续很大,说明提交一直在失败。
func (s *Store) Insert(ctx context.Context, msgs []Message) (int, error) {
	if len(msgs) == 0 {
		return 0, nil
	}
	now := time.Now().UnixMilli()
	written := 0
	for start := 0; start < len(msgs); start += insertBatchSize {
		end := min(start+insertBatchSize, len(msgs))
		n, err := s.insertChunk(ctx, msgs[start:end], now)
		if err != nil {
			// 已经写入的分片不回滚:它们已经落库,重试时会命中去重。
			return written, err
		}
		written += n
	}
	return written, nil
}

// insertChunk 用 unnest 把整片塞进一条语句。
//
// 不用 :copyfrom —— 它不支持 ON CONFLICT,重复消费会直接报主键冲突。
// 也不用逐条 INSERT —— 一次 fetch 可能有几千条,逐条往返撑不住。
func (s *Store) insertChunk(ctx context.Context, msgs []Message, now int64) (int, error) {
	var (
		convs   = make([]string, len(msgs))
		seqs    = make([]int64, len(msgs))
		senders = make([]int64, len(msgs))
		kinds   = make([]string, len(msgs))
		bodies  = make([][]byte, len(msgs))
		tss     = make([]int64, len(msgs))
		offsets = make([]int64, len(msgs))
		stored  = make([]int64, len(msgs))
	)
	for i, m := range msgs {
		convs[i] = m.Conv
		seqs[i] = m.Seq
		senders[i] = m.Sender
		kinds[i] = m.Kind
		bodies[i] = m.Body
		tss[i] = m.Ts
		offsets[i] = m.RawOffset
		stored[i] = now
	}

	tag, err := s.pool.Exec(ctx, insertMsgSQL,
		convs, seqs, senders, kinds, bodies, tss, offsets, stored)
	if err != nil {
		return 0, fmt.Errorf("store: insert %d messages: %w", len(msgs), err)
	}
	return int(tag.RowsAffected()), nil
}

// 八个等长数组按列顺序对齐。SELECT * 依赖 unnest 的输出顺序与参数顺序
// 一致 —— 这是 PostgreSQL 的保证,但列定义改动时必须同步改这里。
const insertMsgSQL = `
INSERT INTO conv_msg (conv_id, seq, sender, kind, body, ts, raw_offset, stored_ts)
SELECT * FROM unnest(
    $1::text[], $2::bigint[], $3::bigint[], $4::text[],
    $5::bytea[], $6::bigint[], $7::bigint[], $8::bigint[]
)
ON CONFLICT (conv_id, seq) DO NOTHING`

// LoadRange 倒序取一段历史:seq 严格小于 beforeSeq 的最近 limit 条。
// 从最新开始翻时把 beforeSeq 传 math.MaxInt64。
func (s *Store) LoadRange(ctx context.Context, convID string, beforeSeq int64, limit int32) ([]Message, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.q.LoadMsgRange(ctx, msgstore.LoadMsgRangeParams{
		ConvID:    convID,
		BeforeSeq: beforeSeq,
		RowLimit:  limit,
	})
	if err != nil {
		return nil, fmt.Errorf("store: load range %s<%d: %w", convID, beforeSeq, err)
	}
	out := make([]Message, len(rows))
	for i, r := range rows {
		out[i] = Message{
			Conv:      r.ConvID,
			Seq:       r.Seq,
			Sender:    r.Sender,
			Kind:      r.Kind,
			Body:      r.Body,
			Ts:        r.Ts,
			RawOffset: r.RawOffset,
		}
	}
	return out, nil
}

// MaxSeq 返回会话当前的最大 seq,0 表示还没有消息。
func (s *Store) MaxSeq(ctx context.Context, convID string) (int64, error) {
	n, err := s.q.MaxMsgSeq(ctx, convID)
	if err != nil {
		return 0, fmt.Errorf("store: max seq %s: %w", convID, err)
	}
	return n, nil
}

// LoadAfter 正序取 seq 严格大于 afterSeq 的最早 limit 条。
//
// 与 LoadRange 的方向相反:那个用来往上翻历史,这个用来补齐缺口 ——
// 客户端带着自己已有的最大 seq 回来,只取之后的部分。
func (s *Store) LoadAfter(ctx context.Context, convID string, afterSeq int64, limit int32) ([]Message, error) {
	if limit <= 0 {
		return nil, nil
	}
	rows, err := s.q.LoadMsgAfter(ctx, msgstore.LoadMsgAfterParams{
		ConvID:   convID,
		AfterSeq: afterSeq,
		RowLimit: limit,
	})
	if err != nil {
		return nil, fmt.Errorf("store: load after %s>%d: %w", convID, afterSeq, err)
	}
	out := make([]Message, len(rows))
	for i, r := range rows {
		out[i] = Message{
			Conv:      r.ConvID,
			Seq:       r.Seq,
			Sender:    r.Sender,
			Kind:      r.Kind,
			Body:      r.Body,
			Ts:        r.Ts,
			RawOffset: r.RawOffset,
		}
	}
	return out, nil
}

// Load 取单条。测试与排障用。
func (s *Store) Load(ctx context.Context, convID string, seq int64) (Message, error) {
	r, err := s.q.LoadMsg(ctx, msgstore.LoadMsgParams{ConvID: convID, Seq: seq})
	if err != nil {
		return Message{}, fmt.Errorf("store: load %s/%d: %w", convID, seq, err)
	}
	return Message{
		Conv:      r.ConvID,
		Seq:       r.Seq,
		Sender:    r.Sender,
		Kind:      r.Kind,
		Body:      r.Body,
		Ts:        r.Ts,
		RawOffset: r.RawOffset,
	}, nil
}

// LoadTarget 取一条消息,用于「这条能不能撤回」的判定。
//
// 与 Load 的差别是「不存在」的表达方式:第二个返回值 false 而不是 error。
// 撤回路径必须区分三种情况,压成两种就会出错:
//
//	找到了        → 正常判定
//	没有这一行    → 可能是还没落库(发送 ack 只表示 seq 已分配),要重试
//	查询失败      → 故障,要退避重试
//
// 把「没有」也做成 error,调用方只能靠 errors.Is 去猜是哪种错,而猜错的
// 后果是把「刚发出去就想撤」判成「消息不存在」。
func (s *Store) LoadTarget(ctx context.Context, convID string, seq int64) (Message, bool, error) {
	r, err := s.q.LoadMsg(ctx, msgstore.LoadMsgParams{ConvID: convID, Seq: seq})
	if errors.Is(err, pgx.ErrNoRows) {
		return Message{}, false, nil
	}
	if err != nil {
		return Message{}, false, fmt.Errorf("store: load target %s/%d: %w", convID, seq, err)
	}
	return Message{
		Conv:      r.ConvID,
		Seq:       r.Seq,
		Sender:    r.Sender,
		Kind:      r.Kind,
		Body:      r.Body,
		Ts:        r.Ts,
		RawOffset: r.RawOffset,
	}, true, nil
}
