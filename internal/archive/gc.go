package archive

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// GC 收三类垃圾,来源各不相同:
//
//  1. **过期的导出产物**(24 小时)—— `object_expires_at` 到期了,但没有任何
//     东西去删对象。这是纯漏做:列已经写进任务行了,只是没人看它。
//  2. **过期的导出任务行**(READY 7 天 / FAILED 1 天)—— 临时状态表,不清理
//     会随每次冷读无限增长。
//  3. **孤儿归档对象** —— 两个来源:Put 成功但 PG 事务失败(进程在中间崩了),
//     以及迟到的旧行让同 (conv, from_seq) 的 key 变了(`ON CONFLICT DO UPDATE`
//     换了 object_key,旧对象再没人引用)。
//
// 还有第四件事,它删的不是垃圾而是**不存在的引用**:索引指向的对象已经没了。
// 这时的正确反应既不是假装 ARCHIVED(客户端会反复建必然失败的导出任务),
// 也不是装作没发生 —— 而是删掉索引行、把清理水位推上去,让 older 变成
// EXPIRED。这个状态几乎只有一个来源:purge「先删对象、再删索引」中间崩了。
//
// # 为什么 GC 的规则必须保守
//
// 它是全系统唯一有删除权限的地方。判错一次就是不可恢复的数据丢失,而且没有
// 任何下游能发现它(客户端只会看到「历史已过期」)。所以三条护栏:
//
//   - key 看不懂就不动(不是本系统写的对象,绝不删);
//   - 太新的孤儿不动(可能正在 Put,事务还没提交);
//   - Stat 报的不是「不存在」就不动(存储抖动时不能当成数据丢了)。

// Blobs 是 GC 需要的全部对象存储能力。
//
// 组合而不是让 BlobStore 长出 List:写路径不该有列目录权限。这里单独立一个
// 名字,是为了让「谁能列目录」在签名上就是显式的。
type Blobs interface {
	BlobStore
	BlobLister
}

// GCConfig 是 GC 的运行参数。零值取默认。
type GCConfig struct {
	// ReadyRowTTL 是 READY 任务行的保留期,默认 7 天。过了就连对象一起删。
	ReadyRowTTL time.Duration
	// FailedRowTTL 是 FAILED 任务行的保留期,默认 1 天。失败的任务重试
	// 也没意义,客户端会重建。
	FailedRowTTL time.Duration
	// OrphanGrace 是孤儿对象的最小年龄,默认 7 天。
	//
	// 不用更短:存档是每天一次,而「Put 完成、事务未提交」这个窗口里对象
	// 看起来就是孤儿。7 天的宽限期让任何正常流程都不可能被误伤。
	OrphanGrace time.Duration
	// Batch 是每批处理量,默认 200。
	Batch int
	// SweepConcurrency 是悬空扫描并发 HEAD 的对象存储请求数,默认 8。
	// HEAD 是 2-5ms 的内网往返,串行扫百万行就是小时级;并发把往返叠起来,
	// 但仍要限流:对象存储的每连接 QPS 与 GC 本身的正确性都不需要更高并发。
	SweepConcurrency int
}

func (c GCConfig) withDefaults() GCConfig {
	if c.ReadyRowTTL <= 0 {
		c.ReadyRowTTL = 7 * 24 * time.Hour
	}
	if c.FailedRowTTL <= 0 {
		c.FailedRowTTL = 24 * time.Hour
	}
	if c.OrphanGrace <= 0 {
		c.OrphanGrace = 7 * 24 * time.Hour
	}
	if c.Batch <= 0 {
		c.Batch = 200
	}
	if c.SweepConcurrency <= 0 {
		c.SweepConcurrency = 8
	}
	return c
}

// GCStats 是一轮 GC 的结果。字段只用于日志与断言,不参与控制流。
type GCStats struct {
	Scanned       int // 列出的对象总数
	ExportObjects int // 删掉的过期导出产物
	ExportRows    int // 删掉的过期任务行(连带产物)
	OrphanObjects int // 删掉的孤儿归档对象
	DanglingIndex int // 删掉的悬空索引行
}

// Collector 跑 GC。它没有状态:每轮都是全量扫描,进度由数据本身表达。
type Collector struct {
	pool  *pgxpool.Pool
	blobs Blobs
	cfg   GCConfig
	log   *slog.Logger
}

func NewCollector(pool *pgxpool.Pool, blobs Blobs, cfg GCConfig, log *slog.Logger) *Collector {
	if log == nil {
		log = slog.Default()
	}
	return &Collector{pool: pool, blobs: blobs, cfg: cfg.withDefaults(), log: log}
}

// RunOnce 跑一轮。
//
// 顺序:先清导出(对象、行),再清孤儿对象,最后收敛悬空索引。前两个是
// 回收空间,第三个改的是「读路径会看到的状态」,放最后是因为它最重
// (逐个 Stat),而且失败了不该影响前两个的成果。
func (c *Collector) RunOnce(ctx context.Context) (GCStats, error) {
	var st GCStats
	now := time.Now()

	if err := c.sweepExportObjects(ctx, now, &st); err != nil {
		return st, fmt.Errorf("archive: GC 导出产物: %w", err)
	}
	if err := c.sweepExportRows(ctx, now, &st); err != nil {
		return st, fmt.Errorf("archive: GC 导出任务行: %w", err)
	}
	if err := c.sweepOrphans(ctx, now, &st); err != nil {
		return st, fmt.Errorf("archive: GC 孤儿对象: %w", err)
	}
	if err := c.sweepDangling(ctx, &st); err != nil {
		return st, fmt.Errorf("archive: GC 悬空索引: %w", err)
	}

	if st.ExportObjects+st.ExportRows+st.OrphanObjects+st.DanglingIndex > 0 {
		c.log.Info("GC 完成", "scanned", st.Scanned, "export_objects", st.ExportObjects,
			"export_rows", st.ExportRows, "orphans", st.OrphanObjects, "dangling", st.DanglingIndex)
	}
	return st, nil
}

// sweepExportObjects 删掉过期产物的对象,保留任务行。
//
// 保留行是有意的:客户端可能还拿着 task_id 在轮询,行没了会得到 404,
// 而它想知道的是「我的导出怎么没了」。留着行、清空 object_key,客户端看到
// 的是 READY + rows>0 + 没有下载地址 —— 一个能区分于「冷区本来就空」
// (rows=0)的状态。
func (c *Collector) sweepExportObjects(ctx context.Context, now time.Time, st *GCStats) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		type item struct {
			id  string
			key string
		}
		var items []item
		rows, err := c.pool.Query(ctx, `
			SELECT task_id, object_key FROM conv_msg_cold_export
			WHERE object_key <> '' AND object_expires_at > 0 AND object_expires_at < $1
			ORDER BY object_expires_at LIMIT $2`,
			now.UnixMilli(), c.cfg.Batch)
		if err != nil {
			return err
		}
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.id, &it.key); err != nil {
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
			// 先删对象再清 key:反过来的话,清完 key 就再没有任何地方
			// 记得这个对象,它只能等孤儿扫描(而孤儿扫描只看归档前缀)。
			if err := c.blobs.Delete(ctx, it.key); err != nil {
				return err
			}
			if _, err := c.pool.Exec(ctx,
				`UPDATE conv_msg_cold_export SET object_key = '', updated_at = $2 WHERE task_id = $1`,
				it.id, now.UnixMilli()); err != nil {
				return err
			}
			st.ExportObjects++
		}
	}
}

// sweepExportRows 删掉过期的任务行,连带它的产物。
//
// 只清 READY 与 FAILED。PENDING / RUNNING 留给导出 worker:它们会由
// 「attempts 上限」收敛成 FAILED,而 GC 替它判死会让「archiver 停了一小时」
// 变成「用户的任务凭空消失」。
func (c *Collector) sweepExportRows(ctx context.Context, now time.Time, st *GCStats) error {
	readyBefore := now.Add(-c.cfg.ReadyRowTTL).UnixMilli()
	failedBefore := now.Add(-c.cfg.FailedRowTTL).UnixMilli()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		type item struct {
			id  string
			key string
		}
		var items []item
		rows, err := c.pool.Query(ctx, `
			SELECT task_id, object_key FROM conv_msg_cold_export
			WHERE (status = $1 AND created_at < $2)
			   OR (status = $3 AND created_at < $4)
			ORDER BY created_at LIMIT $5`,
			StatusReady, readyBefore, StatusFailed, failedBefore, c.cfg.Batch)
		if err != nil {
			return err
		}
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.id, &it.key); err != nil {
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
			// 对象可能已经被 sweepExportObjects 删掉了。Delete 对「本来
			// 就不存在」返回 nil,所以这里不需要先判空。
			if it.key != "" {
				if err := c.blobs.Delete(ctx, it.key); err != nil {
					return err
				}
			}
			if _, err := c.pool.Exec(ctx,
				`DELETE FROM conv_msg_cold_export WHERE task_id = $1`, it.id); err != nil {
				return err
			}
			st.ExportRows++
		}
	}
}

// sweepOrphans 删掉对象存储里没有行引用的对象。
//
// 两类都被它管,因为它们的孤儿形态一样(对象在、引用没了):
//   - 归档对象 → 引用在 conv_msg_cold_index.object_key
//   - 导出对象 → 引用在 conv_msg_cold_export.object_key
//
// 判定是「对象 − 引用」,不是「引用 − 对象」:前者是垃圾,后者是数据丢失,
// 两件事分开处理(后者见 sweepDangling)。
func (c *Collector) sweepOrphans(ctx context.Context, now time.Time, st *GCStats) error {
	batch := make([]BlobObject, 0, c.cfg.Batch)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		live, err := c.liveKeys(ctx, batch)
		if err != nil {
			return err
		}
		for _, o := range batch {
			if live[o.Key] {
				continue
			}
			if err := c.blobs.Delete(ctx, o.Key); err != nil {
				return err
			}
			st.OrphanObjects++
			c.log.Warn("删除孤儿对象", "key", o.Key, "size", o.Size, "mod", o.ModTime)
		}
		batch = batch[:0]
		return nil
	}

	err := c.blobs.List(ctx, "", func(o BlobObject) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		st.Scanned++
		if !isArchiveKey(o.Key) && !isExportKey(o.Key) {
			// 看不懂的绝不动:可能是别的系统写进同一个 bucket 的,
			// 也可能是将来新增的对象类型,而这个版本的 GC 不认识它。
			return nil
		}
		if now.Sub(o.ModTime) < c.cfg.OrphanGrace {
			// 可能正在写:archiveConv 是先 Put 再提交事务,Exporter 也是
			// 先 Put 再写任务行。中间对象在两张表里都查不到。
			return nil
		}
		batch = append(batch, o)
		if len(batch) >= c.cfg.Batch {
			return flush()
		}
		return nil
	})
	if err != nil {
		return err
	}
	return flush()
}

// liveKeys 返回这批对象里还被引用的那些。两张表分开查:归档对象与导出
// 对象的引用在不同的表里,合成一条 SQL 会写成 UNION,而那一半的行永远用不上。
func (c *Collector) liveKeys(ctx context.Context, objs []BlobObject) (map[string]bool, error) {
	var arch, exp []string
	for _, o := range objs {
		if isExportKey(o.Key) {
			exp = append(exp, o.Key)
		} else {
			arch = append(arch, o.Key)
		}
	}
	out := make(map[string]bool, len(objs))
	if len(arch) > 0 {
		if err := collectKeys(ctx, c.pool, out, arch,
			`SELECT object_key FROM conv_msg_cold_index WHERE object_key = ANY($1::text[])`); err != nil {
			return nil, err
		}
	}
	if len(exp) > 0 {
		if err := collectKeys(ctx, c.pool, out, exp,
			`SELECT object_key FROM conv_msg_cold_export WHERE object_key = ANY($1::text[])`); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func collectKeys(ctx context.Context, pool *pgxpool.Pool, out map[string]bool, keys []string, sql string) error {
	rows, err := pool.Query(ctx, sql, keys)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			return err
		}
		out[k] = true
	}
	return rows.Err()
}

// sweepDangling 收敛「索引在、对象没了」的行。
//
// 做法是删索引行 + 把 floor 推到这一行的 to_seq。效果是那个会话的 older
// 从 ARCHIVED 变成 EXPIRED —— 客户端看到「历史已过期」,而不是「有,但要
// 另走一趟」然后建一个必然失败的导出任务。
//
// 为什么不试图恢复:对象没了就是没了。索引行留着只会让每一次冷读都失败,
// 而且失败得毫无线索(worker 的 error 是 cold_data_expired,但没人会去看)。
func (c *Collector) sweepDangling(ctx context.Context, st *GCStats) error {
	// 游标落库:每页处理完前进,一轮扫完清零。原来每轮从头开始,进程重启
	// 或单轮超时后永远扫不到后半段。
	lastConv, lastFrom, err := c.loadSweepCursor(ctx)
	if err != nil {
		return err
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		type item struct {
			conv string
			from int64
			to   int64
			toTS int64
			key  string
		}
		var items []item
		rows, err := c.pool.Query(ctx, `
			SELECT conv_id, from_seq, to_seq, to_ts, object_key
			FROM conv_msg_cold_index
			WHERE (conv_id, from_seq) > ($1::text, $2::bigint)
			ORDER BY conv_id, from_seq LIMIT $3`,
			lastConv, lastFrom, c.cfg.Batch)
		if err != nil {
			return err
		}
		for rows.Next() {
			var it item
			if err := rows.Scan(&it.conv, &it.from, &it.to, &it.toTS, &it.key); err != nil {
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
			// 扫完一轮:游标清零,下一轮从头开始(索引行会被归档/GC 改变)。
			return c.saveSweepCursor(ctx, "", 0)
		}

		// 并发 HEAD,带背压(信号量 = 并发上限)。结果串行处理:删索引行
		// 是事务,不值得并发,而 HEAD 才是耗时的大头。
		type checked struct {
			it      item
			missing bool
		}
		results := make([]checked, len(items))
		var wg sync.WaitGroup
		sem := make(chan struct{}, c.cfg.SweepConcurrency)
		for i, it := range items {
			wg.Add(1)
			go func(i int, it item) {
				defer wg.Done()
				sem <- struct{}{}
				defer func() { <-sem }()
				_, err := c.blobs.Stat(ctx, it.key)
				switch {
				case err == nil:
					results[i] = checked{it: it}
				case errors.Is(err, ErrNotFound):
					results[i] = checked{it: it, missing: true}
				default:
					// 存储抖动、权限、超时 —— 此时「对象不存在」是一个没有
					// 证据的猜测,不能据此删索引。
					c.log.Warn("GC 跳过:对象状态未知", "key", it.key, "err", err)
					results[i] = checked{it: it}
				}
			}(i, it)
		}
		wg.Wait()

		for _, r := range results {
			if !r.missing {
				continue
			}
			if err := c.dropIndexRow(ctx, r.it.conv, r.it.from, r.it.to, r.it.toTS); err != nil {
				return err
			}
			st.DanglingIndex++
			c.log.Error("索引指向的对象不存在,已按过期处理",
				"conv", r.it.conv, "from", r.it.from, "to", r.it.to, "key", r.it.key)
		}

		last := items[len(items)-1]
		lastConv, lastFrom = last.conv, last.from
		if err := c.saveSweepCursor(ctx, lastConv, lastFrom); err != nil {
			return err
		}
	}
}

// loadSweepCursor / saveSweepCursor 读写悬空扫描的持久化游标。
const sweepCursorName = "dangling"

func (c *Collector) loadSweepCursor(ctx context.Context) (string, int64, error) {
	var conv string
	var from int64
	err := c.pool.QueryRow(ctx,
		`SELECT cursor_conv, cursor_from FROM archive_gc_cursor WHERE name=$1`,
		sweepCursorName).Scan(&conv, &from)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", 0, nil
	}
	if err != nil {
		return "", 0, fmt.Errorf("archive: 读 GC 游标: %w", err)
	}
	return conv, from, nil
}

func (c *Collector) saveSweepCursor(ctx context.Context, conv string, from int64) error {
	_, err := c.pool.Exec(ctx, `
		INSERT INTO archive_gc_cursor (name, cursor_conv, cursor_from, updated_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (name) DO UPDATE SET
			cursor_conv = EXCLUDED.cursor_conv,
			cursor_from = EXCLUDED.cursor_from,
			updated_at  = EXCLUDED.updated_at`,
		sweepCursorName, conv, from, time.Now().UnixMilli())
	if err != nil {
		return fmt.Errorf("archive: 写 GC 游标: %w", err)
	}
	return nil
}

// dropIndexRow 删索引行并把清理水位推上去。两件事必须同一个事务:
// 只删行会让 older 退回 NONE(谎报「到底了」),只推水位会让索引留着
// 一行永远读不到的对象。
func (c *Collector) dropIndexRow(ctx context.Context, conv string, from, to, toTS int64) error {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx,
		`DELETE FROM conv_msg_cold_index WHERE conv_id = $1 AND from_seq = $2`, conv, from); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO conv_msg_cold_floor (conv_id, purged_before_seq, purged_before_ts, updated_at)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (conv_id) DO UPDATE SET
			purged_before_seq = GREATEST(conv_msg_cold_floor.purged_before_seq, EXCLUDED.purged_before_seq),
			purged_before_ts  = GREATEST(conv_msg_cold_floor.purged_before_ts,  EXCLUDED.purged_before_ts),
			updated_at = EXCLUDED.updated_at`,
		conv, to, toTS, time.Now().UnixMilli()); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// isArchiveKey 判断一个 key 是不是本系统写的归档对象。
//
// 形状: <shard>/<conv>/<YYYY-MM>.<from>-<to>.jsonl.zst
//
// 这是 GC 的护栏,不是校验:key 不认识就绝对不删。导出对象(export/...)
// 也会被它排除 —— 那些由 sweepExportObjects 按任务行管理,不靠列目录。
func isArchiveKey(key string) bool {
	parts := strings.Split(key, "/")
	if len(parts) != 3 {
		return false
	}
	if len(parts[0]) != 2 || !isHexString(parts[0]) {
		return false
	}
	base := strings.TrimSuffix(parts[2], ".jsonl.zst")
	if base == parts[2] {
		return false // 后缀没匹配上
	}
	// base = YYYY-MM.<from>-<to>
	dot := strings.IndexByte(base, '.')
	if dot != 7 || !isMonth(base[:dot]) {
		return false
	}
	rest := base[dot+1:]
	dash := strings.IndexByte(rest, '-')
	if dash <= 0 || dash == len(rest)-1 {
		return false
	}
	return allDigits(rest[:dash]) && allDigits(rest[dash+1:])
}

// isExportKey 判断一个 key 是不是本系统写的导出对象。
//
// 形状: export/<shard>/<conv>/<task_id>.jsonl.gz
//
// 它和归档对象一样是「我们写的」,所以孤儿要回收;但它归任务行管,
// 不参与「索引是否存在」的判定 —— 两张表分别在 liveKeys 里查。
func isExportKey(key string) bool {
	parts := strings.Split(key, "/")
	if len(parts) != 4 || parts[0] != "export" {
		return false
	}
	if len(parts[1]) != 2 || !isHexString(parts[1]) {
		return false
	}
	if !strings.HasSuffix(parts[3], ".jsonl.gz") {
		return false
	}
	// 去掉后缀之后要剩下 task_id:空文件名不是我们写的。
	return len(parts[3]) > len(".jsonl.gz")
}

func isHexString(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func isMonth(s string) bool {
	return len(s) == 7 && allDigits(s[:4]) && s[4] == '-' && allDigits(s[5:])
}

func allDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
