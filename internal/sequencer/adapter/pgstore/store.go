// Package pgstore 用 PostgreSQL(pgx v5)实现 seq.Store。
//
// 静态语句走 sqlc 生成的 sqlcgen.Queries(定义在 queries/seq.sql);
// 参数形状无法被 sqlc 推导的语句直接走 pgx.Tx —— 目前只有 Snapshot 里的
// 批量 upsert 一条,见 upsertConvSeq 的注释。
//
// 改 SQL 后跑 `make sqlc`,生成物入库。
package pgstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/plsenp/linkx/internal/sequencer/adapter/pgstore/sqlcgen"
)

// upsertConvSeq 是唯一手写的语句:sqlc 无法把三个切片绑定到
// unnest($1::text[], $2::bigint[], $3::integer[])。SQL 本身是静态的,
// 只是参数形状不在 sqlc 的推导范围内,所以按约定直接走驱动。
//
// WHERE 的两个条件都是围栏,不是优化:
//
//   - partition 相同(或旧行 NULL=迁移前的未知分区)才允许写。不同的分区
//     来写说明「一个 conv 只落一个分区」已经被破坏,继续写会制造第二套 seq。
//   - last_seq 不能回退。正常快照只会前进;回退说明本实例的内存状态比库旧,
//     那是另一种分叉。
//
// 条件不满足时这一行不会被更新,**也不会出现在 RETURNING 里**;调用方据此
// 判定冲突并放弃分区。epoch 栅栏挡的是「同一个分区的两个 owner」,
// 这两条挡的是「同一个 conv 的两个分区」—— 两道栅栏守的是不同的不变量。
const upsertConvSeq = `
INSERT INTO conv_seq (conv_id, last_seq, partition)
SELECT * FROM unnest($1::text[], $2::bigint[], $3::integer[])
ON CONFLICT (conv_id) DO UPDATE
SET last_seq  = EXCLUDED.last_seq,
    partition = EXCLUDED.partition
WHERE (conv_seq.partition IS NULL OR conv_seq.partition = EXCLUDED.partition)
  AND conv_seq.last_seq <= EXCLUDED.last_seq
RETURNING conv_id`

// insertEventDedup 批量写持久去重(与 upsertConvSeq 同理:sqlc 推导不出
// unnest 的多数组参数形状)。
//
// ON CONFLICT DO NOTHING 而不是覆盖:同一 key 出现第二行只可能是「同一条事件
// 在窗口过期后被重投、且两次分配都发生在保留期之前」—— 那时时间线里已经
// 有两条记录了,保留最早的那条 seq 更接近事实,也保证重放结果稳定。
const insertEventDedup = `
INSERT INTO seq_evt_dedup (key, seq, allocated_ts)
SELECT * FROM unnest($1::bytea[], $2::bigint[], $3::bigint[])
ON CONFLICT (key) DO NOTHING`

type Store struct {
	pool *pgxpool.Pool
	q    *sqlcgen.Queries
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, q: sqlcgen.New(pool)}
}

// Claim 在单条语句内完成 epoch++ 并读出检查点。
// 此后旧 owner 的快照事务因 epoch 不匹配而被拒绝。
func (s *Store) Claim(ctx context.Context, partition int32) (seq.Claim, error) {
	row, err := s.q.ClaimPartition(ctx, partition)
	if errors.Is(err, pgx.ErrNoRows) {
		return seq.Claim{}, fmt.Errorf("partition %d is not seeded in seq_ckpt", partition)
	}
	if err != nil {
		return seq.Claim{}, err
	}
	return seq.Claim{Epoch: row.Epoch, RawOffset: row.RawOffset, RawTs: row.RawTs}, nil
}

func (s *Store) LoadConvSeq(ctx context.Context, ids []string) (map[string]int64, error) {
	rows, err := s.q.LoadConvSeq(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(rows))
	for _, r := range rows {
		out[r.ConvID] = r.LastSeq
	}
	return out, nil
}

func (s *Store) LoadDedupSegs(ctx context.Context, partition int32, sinceTs int64) ([][]byte, error) {
	return s.q.LoadDedupSegs(ctx, sqlcgen.LoadDedupSegsParams{
		Partition: partition,
		SinceTs:   sinceTs,
	})
}

// LoadEventDedup 批量查非用户记录的持久去重键。
//
// 一个批次只查一次(worker 的 prefetch),纯用户消息批次根本不会调到这里。
func (s *Store) LoadEventDedup(ctx context.Context, keys []seq.EventKey) (map[seq.EventKey]int64, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	raw := make([][]byte, len(keys))
	for i, k := range keys {
		raw[i] = k[:]
	}
	rows, err := s.q.LoadEventDedup(ctx, raw)
	if err != nil {
		return nil, fmt.Errorf("load event dedup: %w", err)
	}
	out := make(map[seq.EventKey]int64, len(rows))
	for _, r := range rows {
		if len(r.Key) != 16 {
			return nil, fmt.Errorf("load event dedup: key is %d bytes, want 16", len(r.Key))
		}
		var k seq.EventKey
		copy(k[:], r.Key)
		out[k] = r.Seq
	}
	return out, nil
}

// Snapshot 是整个设计的"栅栏":AdvanceCheckpoint 带 epoch 条件推进检查点,
// 0 行受影响说明已有更新的 owner,整个事务回滚并返回 ErrFenced。
// 同一 epoch 内只有本实例写入且 offset 单调,所以条件用 <= 以便重试幂等。
func (s *Store) Snapshot(ctx context.Context, snap seq.Snapshot) (err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
		}
	}()

	q := s.q.WithTx(tx)
	n, err := q.AdvanceCheckpoint(ctx, sqlcgen.AdvanceCheckpointParams{
		Partition: snap.Partition,
		Epoch:     snap.Epoch,
		RawOffset: snap.RawOffset,
		RawTs:     snap.RawTs,
	})
	if err != nil {
		return err
	}
	if n == 0 {
		return seq.ErrFenced
	}

	if len(snap.Convs) > 0 {
		ids := make([]string, len(snap.Convs))
		lasts := make([]int64, len(snap.Convs))
		parts := make([]int32, len(snap.Convs))
		// 期望被写入的会话集合。RETURNING 少了谁,谁就是冲突。
		want := make(map[string]int64, len(snap.Convs))
		for i, c := range snap.Convs {
			ids[i], lasts[i], parts[i] = c.ID, c.Last, snap.Partition
			want[c.ID] = c.Last
		}
		rows, qerr := tx.Query(ctx, upsertConvSeq, ids, lasts, parts)
		if qerr != nil {
			return fmt.Errorf("upsert conv_seq: %w", qerr)
		}
		for rows.Next() {
			var id string
			if err = rows.Scan(&id); err != nil {
				rows.Close()
				return fmt.Errorf("scan conv_seq: %w", err)
			}
			delete(want, id)
		}
		rows.Close()
		if err = rows.Err(); err != nil {
			return fmt.Errorf("upsert conv_seq: %w", err)
		}
		if len(want) > 0 {
			// 只报一个例子:出现一个冲突通常意味着分区映射已经整体漂移,
			// 列出全部只会把日志刷成噪音。
			for id, last := range want {
				return fmt.Errorf("%w: conv %q cannot be written to partition %d (last_seq %d); "+
					"partition mapping has changed — do not raise topic partition counts on a live write path",
					seq.ErrConvSeqConflict, id, snap.Partition, last)
			}
		}
	}

	if len(snap.DedupSeg) > 0 {
		if err = q.InsertDedupSeg(ctx, sqlcgen.InsertDedupSegParams{
			Partition: snap.Partition,
			EndOffset: snap.RawOffset,
			MaxTs:     snap.DedupMaxTs,
			Entries:   snap.DedupSeg,
		}); err != nil {
			return err
		}
	}

	if err = q.PruneDedupSegs(ctx, sqlcgen.PruneDedupSegsParams{
		Partition: snap.Partition,
		BeforeTs:  snap.PruneBefore,
	}); err != nil {
		return err
	}

	if len(snap.EventDedup) > 0 {
		keys := make([][]byte, len(snap.EventDedup))
		seqs := make([]int64, len(snap.EventDedup))
		tss := make([]int64, len(snap.EventDedup))
		for i, e := range snap.EventDedup {
			keys[i] = e.Key[:]
			seqs[i] = e.Seq
			tss[i] = e.Ts
		}
		if _, err = tx.Exec(ctx, insertEventDedup, keys, seqs, tss); err != nil {
			return fmt.Errorf("insert event dedup: %w", err)
		}
	}

	// 保留期清理与 partition 无关:key 是全局唯一的 128 位摘要。
	// 放在同一事务里,避免另一次往返;删除量按 4s 一个快照摊薄。
	if snap.EvtPruneBefore > 0 {
		if _, err = q.PruneEventDedup(ctx, snap.EvtPruneBefore); err != nil {
			return err
		}
	}

	return tx.Commit(ctx)
}
