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
	seq "github.com/plsenp/linkx/sequencer"
	"github.com/plsenp/linkx/sequencer/adapter/pgstore/sqlcgen"
)

// upsertConvSeq 是唯一手写的语句:sqlc 无法把两个切片绑定到
// unnest($1::text[], $2::bigint[])。SQL 本身是静态的,只是参数形状不在
// sqlc 的推导范围内,所以按约定直接走驱动。
//
// 不加 "last_seq < EXCLUDED" 之类的保护:epoch 栅栏已经保证单写者,
// 加了反而会掩盖状态回退这种必须暴露的 bug。
const upsertConvSeq = `
INSERT INTO conv_seq (conv_id, last_seq)
SELECT * FROM unnest($1::text[], $2::bigint[])
ON CONFLICT (conv_id) DO UPDATE SET last_seq = EXCLUDED.last_seq`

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
		for i, c := range snap.Convs {
			ids[i], lasts[i] = c.ID, c.Last
		}
		if _, err = tx.Exec(ctx, upsertConvSeq, ids, lasts); err != nil {
			return err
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

	return tx.Commit(ctx)
}
