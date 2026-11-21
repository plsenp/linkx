package archive

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/internal/seqmsg"
)

// partitions 是 conv_msg 的分区数。与 migrations/0007 的 MODULUS 必须一致。
//
// 64 个分区逐个遍历而不是查父表:PG 的 HASH 分区号用的是内部 hash 函数,
// 应用层算不出来(它由分区键的 hash_combine 系列组合而成,不是 fnv/md5)。
// 直接按名字遍历,再把「这个分区里有哪些会话」查出来,就不需要知道算法。
const partitions = 64

// Stats 是一轮归档的结果。字段都用于日志与监控,不参与控制流。
type Stats struct {
	Months        int
	Convs         int
	Rows          int64
	Bytes         int64
	Objects       int
	PurgedObjects int
	PurgedRows    int64
	Skipped       int // 读与删之间行数不一致而放弃的会话
}

// Writer 是归档器。它不持有状态:每次 RunOnce 都是一次完整扫描,
// 进度由「热表里还剩什么」隐式表达 —— 没有 checkpoint,也就没有
// checkpoint 与数据不一致的问题。
type Writer struct {
	pool *pgxpool.Pool
	blob BlobStore
	cfg  Config
	log  *slog.Logger
}

func NewWriter(pool *pgxpool.Pool, blob BlobStore, cfg Config, log *slog.Logger) *Writer {
	if log == nil {
		log = slog.Default()
	}
	return &Writer{pool: pool, blob: blob, cfg: cfg, log: log}
}

// errChanged 表示读与删之间数据变了,这个会话本轮放弃。
//
// 触发条件几乎只有一种:有人手工改了 ts,或者 Kafka 被从头重放。正常情况
// 下封存月里不可能出现新行 —— ts 早于 cutoff 90 天,而 Kafka 只保留 3 天
// (不变量 F4)。但「几乎不可能」不等于「不会发生」,所以要用行为兜住。
var errChanged = errors.New("archive: rows changed between read and delete")

// RunOnce 跑一轮:先归档所有可封存月,再清理过期对象。
//
// 顺序不能反:先归档再清理,是为了让本轮新归档的对象有机会被同一个
// 保留期判断 —— 虽然它一定还很新,但这样读起来不需要额外证明。
func (w *Writer) RunOnce(ctx context.Context) (Stats, error) {
	var st Stats
	now := time.Now()

	months, err := w.sealedMonths(ctx, now)
	if err != nil {
		return st, err
	}
	for _, m := range months {
		if err := ctx.Err(); err != nil {
			return st, err
		}
		if err := w.archiveMonth(ctx, m, &st); err != nil {
			return st, fmt.Errorf("archive: 封存 %s: %w", MonthLabel(m), err)
		}
		st.Months++
	}

	if err := w.purge(ctx, now.Add(-w.cfg.Retention).UnixMilli(), &st); err != nil {
		return st, fmt.Errorf("archive: 清理: %w", err)
	}
	return st, nil
}

// sealedMonths 返回本轮要封存的月份,从老到新。
//
// 「整个月都早于 cutoff」才封存,这是月对齐封存的全部含义:今天的 cutoff
// 落在 8 月 19 日,8 月就不能动,7 月及以前可以。
//
// 从 cutoff 所在月往回枚举,但不早于全表最老的 ts。枚举数量还要受
// maxMonthsPerRun 限制:归档器停摆半年后重启,不应该一个进程跑满一整天。
func (w *Writer) sealedMonths(ctx context.Context, now time.Time) ([]time.Time, error) {
	cutoff := now.Add(-w.cfg.HotWindow)
	last := Month(cutoff.UnixMilli()).AddDate(0, -1, 0) // 最后一个可封存月

	var minTS int64
	err := w.pool.QueryRow(ctx, `SELECT COALESCE(MIN(ts), 0)::bigint FROM conv_msg`).Scan(&minTS)
	if err != nil {
		return nil, fmt.Errorf("archive: 查最老消息: %w", err)
	}
	if minTS == 0 || minTS >= last.AddDate(0, 1, 0).UnixMilli() {
		return nil, nil // 没有任何数据早于 cutoff 所在月
	}
	oldest := Month(minTS)

	const maxMonthsPerRun = 3
	var out []time.Time
	for m := last; !m.Before(oldest) && len(out) < maxMonthsPerRun; m = m.AddDate(0, -1, 0) {
		out = append(out, m)
	}
	// 翻成从老到新。老的先封存,有数据的大概率在老的月份,先做重活。
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out, nil
}

// archiveMonth 封存一个自然月:遍历 64 个分区,各自处理自己的会话。
func (w *Writer) archiveMonth(ctx context.Context, month time.Time, st *Stats) error {
	from, to := MonthRange(month)
	for p := 0; p < partitions; p++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := w.archivePartition(ctx, partitionTable(p), month, from, to, st); err != nil {
			return err
		}
	}
	return nil
}

// partitionTable 返回分区表名。p 来自循环,不是外部输入,不存在注入;
// 仍然写成格式化的形式,是为了让 grep "conv_msg_p" 能找到所有用点。
func partitionTable(p int) string {
	return fmt.Sprintf("conv_msg_p%02d", p)
}

// archivePartition 在一个分区里按 conv_id 顺序分页处理。
//
// 用 keyset(conv_id > last)而不是 OFFSET:OFFSET 在深页上会让 PG 重新
// 扫过前面所有分组,而归档一次可能要翻几十页。
func (w *Writer) archivePartition(ctx context.Context, table string, month time.Time, from, to int64, st *Stats) error {
	last := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		convs, err := w.listConvs(ctx, table, from, to, last, w.cfg.BatchConvs)
		if err != nil {
			return err
		}
		if len(convs) == 0 {
			return nil
		}
		for _, convID := range convs {
			if err := w.archiveConv(ctx, table, convID, month, from, to, st); err != nil {
				if errors.Is(err, errChanged) {
					st.Skipped++
					w.log.Warn("归档跳过:读与删之间数据变了", "conv", convID, "month", MonthLabel(month))
					continue
				}
				return err
			}
		}
		if len(convs) < w.cfg.BatchConvs {
			return nil
		}
		last = convs[len(convs)-1]
	}
}

func (w *Writer) listConvs(ctx context.Context, table string, from, to int64, after string, limit int) ([]string, error) {
	// 表名来自 partitionTable,不是外部输入。
	sql := fmt.Sprintf(`SELECT conv_id FROM %s
		WHERE ts >= $1 AND ts < $2 AND conv_id > $3
		GROUP BY conv_id ORDER BY conv_id LIMIT $4`, table)
	rows, err := w.pool.Query(ctx, sql, from, to, after, limit)
	if err != nil {
		return nil, fmt.Errorf("archive: 列出 %s 的会话: %w", table, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// archiveConv 把一个会话的一个月搬进对象存储。
//
// 顺序即正确性:对象写完并 Stat 校验之后才动 PG。反过来的话,崩溃会留下
// 「索引指不到的对象」或「哪儿都没有的行」——后者是不可恢复的。
func (w *Writer) archiveConv(ctx context.Context, table, convID string, month time.Time, from, to int64, st *Stats) error {
	msgs, err := w.loadMonth(ctx, table, convID, from, to)
	if err != nil {
		return err
	}
	if len(msgs) == 0 {
		return nil
	}

	key := ArchiveKey(convID, month, msgs[0].Seq, msgs[len(msgs)-1].Seq)

	// 先编码到内存。一个会话一个月的消息通常在几 MB 以内,而流式写要
	// 先知道最终大小(size 必须准确),两遍压缩比这更贵。
	var buf bytes.Buffer
	zw, err := newZstdWriter(&buf)
	if err != nil {
		return fmt.Errorf("archive: zstd: %w", err)
	}
	if _, _, err := writeJSONL(zw, msgs); err != nil {
		_ = zw.Close()
		return err
	}
	if err := zw.Close(); err != nil {
		return fmt.Errorf("archive: zstd close: %w", err)
	}

	if err := w.blob.Put(ctx, key, bytes.NewReader(buf.Bytes()), int64(buf.Len())); err != nil {
		return err
	}
	// Stat 校验大小。对象存储的成功响应只说明「请求被接受了」,对
	// SeaweedFS 这种自建集群,大小对不上是我们能拿到的最便宜的完整性信号。
	got, err := w.blob.Stat(ctx, key)
	if err != nil {
		return err
	}
	if got != int64(buf.Len()) {
		return fmt.Errorf("archive: 对象大小不符 key=%s want=%d got=%d", key, buf.Len(), got)
	}

	// 单事务:插索引 + 删热行。
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	now := time.Now().UnixMilli()
	_, err = tx.Exec(ctx, `
		INSERT INTO conv_msg_cold_index
			(conv_id, from_seq, to_seq, from_ts, to_ts, object_key, rows, bytes, created_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (conv_id, from_seq) DO UPDATE SET
			to_seq = EXCLUDED.to_seq, from_ts = EXCLUDED.from_ts, to_ts = EXCLUDED.to_ts,
			object_key = EXCLUDED.object_key, rows = EXCLUDED.rows, bytes = EXCLUDED.bytes`,
		convID, msgs[0].Seq, msgs[len(msgs)-1].Seq,
		msgs[0].Ts, msgs[len(msgs)-1].Ts, key, len(msgs), buf.Len(), now)
	if err != nil {
		return fmt.Errorf("archive: 插索引: %w", err)
	}

	sql := fmt.Sprintf(`DELETE FROM %s WHERE conv_id = $1 AND ts >= $2 AND ts < $3`, table)
	tag, err := tx.Exec(ctx, sql, convID, from, to)
	if err != nil {
		return fmt.Errorf("archive: 删热行: %w", err)
	}
	// 影响行数必须与读到的条数一致。不一致说明读和删之间这个会话的数据变了
	// (手工改 ts、Kafka 从头重放),此时回滚 —— 否则会删掉没进对象的行,
	// 那是真正的数据丢失,而且重跑也找不回来。
	if tag.RowsAffected() != int64(len(msgs)) {
		return errChanged
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("archive: 提交: %w", err)
	}

	st.Convs++
	st.Rows += int64(len(msgs))
	st.Bytes += int64(buf.Len())
	st.Objects++
	return nil
}

func (w *Writer) loadMonth(ctx context.Context, table, convID string, from, to int64) ([]seqmsg.Message, error) {
	sql := fmt.Sprintf(`SELECT seq, sender, kind, body, ts FROM %s
		WHERE conv_id = $1 AND ts >= $2 AND ts < $3 ORDER BY seq`, table)
	rows, err := w.pool.Query(ctx, sql, convID, from, to)
	if err != nil {
		return nil, fmt.Errorf("archive: 读热行: %w", err)
	}
	defer rows.Close()
	var out []seqmsg.Message
	for rows.Next() {
		var m seqmsg.Message
		if err := rows.Scan(&m.Seq, &m.Sender, &m.Kind, &m.Body, &m.Ts); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// purge 删除超过保留期的归档对象,并把水位写进 floor。
//
// 保留期从 ts 起算(数据产生时间),不是归档时间:用户看到的是「这条消息
// 多老了」,不是「它什么时候被搬走」。归档器停摆一周,从归档时间起算等于
// 给那批数据悄悄续命一周。
func (w *Writer) purge(ctx context.Context, before int64, st *Stats) error {
	const batch = 100
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rows, err := w.pool.Query(ctx, `
			SELECT conv_id, from_seq, to_seq, object_key
			FROM conv_msg_cold_index WHERE to_ts < $1
			ORDER BY to_ts LIMIT $2`, before, batch)
		if err != nil {
			return fmt.Errorf("archive: 查过期对象: %w", err)
		}
		type item struct {
			conv     string
			from, to int64
			key      string
		}
		var items []item
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.conv, &it.from, &it.to, &it.key); err != nil {
				rows.Close()
				return err
			}
			items = append(items, it)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(items) == 0 {
			return nil
		}

		for _, it := range items {
			// 先删对象再删索引:反过来的话,索引没了对象还在,
			// 那个对象永远不会再被引用,只能靠 GC 差集扫出来。
			if err := w.blob.Delete(ctx, it.key); err != nil {
				return err
			}
			tx, err := w.pool.Begin(ctx)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx,
				`DELETE FROM conv_msg_cold_index WHERE conv_id=$1 AND from_seq=$2`,
				it.conv, it.from); err != nil {
				_ = tx.Rollback(ctx)
				return err
			}
			// floor 只增不减:GREATEST 保证并发/重跑都不会把水位往回退。
			if _, err := tx.Exec(ctx, `
				INSERT INTO conv_msg_cold_floor (conv_id, purged_before_seq, purged_before_ts, updated_at)
				VALUES ($1,$2,$3,$4)
				ON CONFLICT (conv_id) DO UPDATE SET
					purged_before_seq = GREATEST(conv_msg_cold_floor.purged_before_seq, EXCLUDED.purged_before_seq),
					purged_before_ts  = GREATEST(conv_msg_cold_floor.purged_before_ts,  EXCLUDED.purged_before_ts),
					updated_at = EXCLUDED.updated_at`,
				it.conv, it.to, before, time.Now().UnixMilli()); err != nil {
				_ = tx.Rollback(ctx)
				return err
			}
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			st.PurgedObjects++
		}
	}
}
