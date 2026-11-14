// Package pgstore 用 PostgreSQL(pgx v5)实现 seq.Store。
package pgstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	seq "github.com/plsenp/linkx/sequencer"
)

type Store struct {
	pool *pgxpool.Pool
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

// Claim 在单条语句内完成 epoch++ 并读出检查点。
// 此后旧 owner 的快照事务因 epoch 不匹配而被拒绝。
func (s *Store) Claim(ctx context.Context, partition int32) (seq.Claim, error) {
	var c seq.Claim
	err := s.pool.QueryRow(ctx,
		`UPDATE seq_ckpt SET epoch = epoch + 1
		 WHERE partition = $1
		 RETURNING epoch, raw_offset, raw_ts`, partition).
		Scan(&c.Epoch, &c.RawOffset, &c.RawTs)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, fmt.Errorf("partition %d is not seeded in seq_ckpt", partition)
	}
	return c, err
}

func (s *Store) LoadConvSeq(ctx context.Context, ids []string) (map[string]int64, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT conv_id, last_seq FROM conv_seq WHERE conv_id = ANY($1)`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]int64, len(ids))
	for rows.Next() {
		var id string
		var last int64
		if err := rows.Scan(&id, &last); err != nil {
			return nil, err
		}
		out[id] = last
	}
	return out, rows.Err()
}

func (s *Store) LoadDedupSegs(ctx context.Context, partition int32, sinceTs int64) ([][]byte, error) {
	rows, err := s.pool.Query(ctx,
		`SELECT entries FROM seq_dedup_seg
		 WHERE partition = $1 AND max_ts >= $2
		 ORDER BY end_offset`, partition, sinceTs)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var b []byte
		if err := rows.Scan(&b); err != nil {
			return nil, err
		}
		out = append(out, b)
	}
	return out, rows.Err()
}

// Snapshot 是整个设计的"栅栏":第一条语句带 epoch 条件推进检查点,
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

	ct, err := tx.Exec(ctx,
		`UPDATE seq_ckpt SET raw_offset = $3, raw_ts = $4
		 WHERE partition = $1 AND epoch = $2 AND raw_offset <= $3`,
		snap.Partition, snap.Epoch, snap.RawOffset, snap.RawTs)
	if err != nil {
		return err
	}
	if ct.RowsAffected() == 0 {
		return seq.ErrFenced
	}

	if len(snap.Convs) > 0 {
		ids := make([]string, len(snap.Convs))
		lasts := make([]int64, len(snap.Convs))
		for i, c := range snap.Convs {
			ids[i], lasts[i] = c.ID, c.Last
		}
		// 不加 "last_seq < EXCLUDED" 之类的保护:epoch 栅栏已经保证单写者,
		// 加了反而会掩盖状态回退这种必须暴露的 bug。
		if _, err = tx.Exec(ctx,
			`INSERT INTO conv_seq (conv_id, last_seq)
			 SELECT * FROM unnest($1::text[], $2::bigint[])
			 ON CONFLICT (conv_id) DO UPDATE SET last_seq = EXCLUDED.last_seq`,
			ids, lasts); err != nil {
			return err
		}
	}

	if len(snap.DedupSeg) > 0 {
		if _, err = tx.Exec(ctx,
			`INSERT INTO seq_dedup_seg (partition, end_offset, max_ts, entries)
			 VALUES ($1, $2, $3, $4)
			 ON CONFLICT DO NOTHING`,
			snap.Partition, snap.RawOffset, snap.DedupMaxTs, snap.DedupSeg); err != nil {
			return err
		}
	}

	if _, err = tx.Exec(ctx,
		`DELETE FROM seq_dedup_seg WHERE partition = $1 AND max_ts < $2`,
		snap.Partition, snap.PruneBefore); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
