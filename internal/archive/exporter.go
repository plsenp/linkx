package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"

	"github.com/plsenp/linkx/internal/seqmsg"
)

// maxObjects 是单个导出任务最多读取的归档对象数。
//
// 一个月一个对象,8 个约等于大半年。设上限不是为了省资源,是为了让单任务
// 的耗时与失败成本有界:一个 5 年的会话如果一次导完,要读 60 个对象、
// 跑十几分钟,中途失败就全白费。超出的部分由 has_more_cold 告诉客户端
// 再建一个任务。
const maxObjects = 8

// AccessChecker 是成员校验。history 服务实现它(单聊看双方、群聊看是否在群),
// Exporter 在真正开始读对象之前再调一次。
//
// 为什么要调两次(建任务时一次、执行时一次):建任务到执行之间可能隔了几秒
// 到几分钟,用户可能已经退群或被踢。导出的是整个会话的历史,不是一条消息,
// 这个窗口不能留。
type AccessChecker interface {
	CanAccess(ctx context.Context, convID string, uid int64) (bool, error)
}

// Exporter 消费导出任务:从归档对象里裁出一段,写成给客户端下载的对象。
type Exporter struct {
	pool   *pgxpool.Pool
	blob   BlobStore
	tasks  *Tasks
	access AccessChecker
	cfg    Config
	log    *slog.Logger
}

func NewExporter(pool *pgxpool.Pool, blob BlobStore, access AccessChecker, cfg Config, log *slog.Logger) *Exporter {
	if log == nil {
		log = slog.Default()
	}
	return &Exporter{
		pool: pool, blob: blob, access: access, cfg: cfg, log: log,
		tasks: NewTasks(pool, TasksConfig{TokenTTL: cfg.TokenTTL, ObjectTTL: cfg.ObjectTTL}),
	}
}

// Run 常驻消费。interval 是两轮之间的间隔,不是任务间隔 —— 有任务时会
// 一次性抢满并发,跑完再睡。
func (e *Exporter) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = 2 * time.Second
	}
	for {
		n, err := e.RunOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			e.log.Error("导出轮次失败", "err", err)
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if n == 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(interval):
			}
		}
	}
}

// RunOnce 抢一批任务并跑完,返回处理的任务数。
func (e *Exporter) RunOnce(ctx context.Context) (int, error) {
	conc := e.cfg.ExportConcurrency
	if conc <= 0 {
		conc = 1
	}
	tasks, err := e.claim(ctx, conc)
	if err != nil {
		return 0, err
	}
	if len(tasks) == 0 {
		return 0, nil
	}

	var wg sync.WaitGroup
	var mu sync.Mutex
	var firstErr error
	for _, tk := range tasks {
		wg.Add(1)
		go func(tk Task) {
			defer wg.Done()
			if err := e.runTask(ctx, tk); err != nil {
				mu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				mu.Unlock()
			}
		}(tk)
	}
	wg.Wait()
	return len(tasks), firstErr
}

// claim 抢最多 n 个可执行任务。
//
// 两种可抢:从未开始的(PENDING),以及「看起来正在跑但其实已经死了」的
// (RUNNING 且 updated_at 超过租约)。后者不需要心跳也能收敛,因为导出
// 单任务通常几秒就结束,5 分钟的租约足够宽。
func (e *Exporter) claim(ctx context.Context, n int) ([]Task, error) {
	now := time.Now().UnixMilli()
	lease := now - leaseTTL.Milliseconds()

	rows, err := e.pool.Query(ctx, `
		UPDATE conv_msg_cold_export
		SET status = $3, attempts = attempts + 1, updated_at = $1
		WHERE task_id IN (
			SELECT task_id FROM conv_msg_cold_export
			WHERE (status = $4 OR (status = $3 AND updated_at < $2))
			  -- 指数退避:第 n 次尝试要等 n*30 秒。不用额外字段,
			  -- attempts 本身就够表达「失败过几次,该等多久」。
			  -- 显式转 bigint:attempts 是 int4,PG 会把 $1 也跟着推断成 int4,
			  -- 而毫秒时间戳早就溢出 int4 了。
			  AND updated_at <= $1::bigint - attempts::bigint * 30000
			ORDER BY created_at
			LIMIT $5
			FOR UPDATE SKIP LOCKED
		)
		RETURNING `+taskColumns,
		now, lease, StatusRunning, StatusPending, n)
	if err != nil {
		return nil, fmt.Errorf("archive: 抢导出任务: %w", err)
	}
	defer rows.Close()
	var out []Task
	for rows.Next() {
		var tk Task
		if err := rows.Scan(taskScan(&tk)...); err != nil {
			return nil, err
		}
		out = append(out, tk)
	}
	return out, rows.Err()
}

// renewLease 在任务执行期间定期续租,直到 ctx 取消。
//
// 租约 5 分钟对「几秒结束的普通导出」足够宽,但大对象/慢 S3 可能超时;
// 不续租的话,另一个实例会把它当成「worker 崩溃」抢走重复计算(内容确定,
// 但白烧 CPU 与带宽,且 token 会被覆盖)。
func (e *Exporter) renewLease(ctx context.Context, taskID string) {
	t := time.NewTicker(leaseTTL / 3)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			rctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			_, err := e.pool.Exec(rctx,
				`UPDATE conv_msg_cold_export SET updated_at=$2 WHERE task_id=$1 AND status=$3`,
				taskID, time.Now().UnixMilli(), StatusRunning)
			cancel()
			if err != nil {
				e.log.Warn("export lease renew failed, another worker may take over",
					"task", taskID, "err", err)
			}
		}
	}
}

func (e *Exporter) runTask(ctx context.Context, tk Task) error {
	// 执行期续租,与 runTask 同生命周期。
	renewCtx, stopRenew := context.WithCancel(ctx)
	defer stopRenew()
	go e.renewLease(renewCtx, tk.ID)
	// 权限复核。失败是终态,不重试 —— 重试一万次也不会让一个已退群的人
	// 重新有权限,只是把队列堵住。
	ok, err := e.access.CanAccess(ctx, tk.ConvID, tk.UID)
	if err != nil {
		return e.retryLater(ctx, tk, fmt.Errorf("权限校验: %w", err))
	}
	if !ok {
		return e.failTask(ctx, tk, "permission_denied")
	}

	msgs, hasMore, err := e.collect(ctx, tk)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			// 归档对象被 purge 了(任务建得早,中间跨过了保留期边界)。
			// 这不是错误,是数据真的没了。
			return e.failTask(ctx, tk, "cold_data_expired")
		}
		return e.retryLater(ctx, tk, err)
	}
	if len(msgs) == 0 {
		return e.markReady(ctx, tk, nil, 0, 0, 0, false, "")
	}

	key := ExportKey(tk.ConvID, tk.ID)
	// 流式压缩到临时文件,不再把整个产物放进 bytes.Buffer:导出体积上限
	// 5000 条 × 单条 body(受帧/gRPC 约束),全量缓冲的峰值就是导出体积。
	// 临时文件同时能拿到准确大小(对象存储的 Put 要求 size)。
	f, err := os.CreateTemp("", "linkx-export-*")
	if err != nil {
		return e.retryLater(ctx, tk, fmt.Errorf("导出临时文件: %w", err))
	}
	defer func() {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}()
	gz := newGzipWriter(f)
	if _, _, err := writeJSONL(gz, msgs); err != nil {
		_ = gz.Close()
		return e.retryLater(ctx, tk, err)
	}
	if err := gz.Close(); err != nil {
		return e.retryLater(ctx, tk, err)
	}
	fi, err := f.Stat()
	if err != nil {
		return e.retryLater(ctx, tk, fmt.Errorf("导出临时文件大小: %w", err))
	}
	size := fi.Size()
	if e.cfg.MaxExportBytes > 0 && size > e.cfg.MaxExportBytes {
		// 超大导出是终态失败:重试不会变小,缩小范围(limit)由客户端做。
		return e.failTask(ctx, tk, "export_too_large")
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return e.retryLater(ctx, tk, err)
	}
	if err := e.blob.Put(ctx, key, f, size); err != nil {
		return e.retryLater(ctx, tk, err)
	}
	if got, err := e.blob.Stat(ctx, key); err != nil {
		return e.retryLater(ctx, tk, err)
	} else if got != size {
		return e.retryLater(ctx, tk, fmt.Errorf("导出对象大小不符 want=%d got=%d", size, got))
	}

	return e.markReady(ctx, tk, msgs, size, msgs[0].Seq, msgs[len(msgs)-1].Seq, hasMore, key)
}

// collect 从归档对象里按方向裁出这一段。
func (e *Exporter) collect(ctx context.Context, tk Task) ([]seqmsg.Message, bool, error) {
	objs, err := e.objects(ctx, tk)
	if err != nil {
		return nil, false, err
	}
	if len(objs) == 0 {
		return nil, false, nil
	}

	limit := int(tk.MaxMsgs)
	var acc []seqmsg.Message
	for i, o := range objs {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		msgs, err := e.readObject(ctx, o.key)
		if err != nil {
			return nil, false, err
		}
		msgs = filterDirection(msgs, tk.Direction, tk.AnchorSeq)
		if tk.Direction == DirBackward {
			// 对象内是升序,我们要的是最新的 limit 条。先把更老的垫在前面,
			// 再从尾部截 —— 反过来做会拿到最老的一段。
			if len(msgs) >= limit-len(acc) {
				acc = append(msgs[len(msgs)-(limit-len(acc)):], acc...)
				break
			}
			acc = append(msgs, acc...)
		} else {
			if len(acc)+len(msgs) >= limit {
				acc = append(acc, msgs[:limit-len(acc)]...)
				break
			}
			acc = append(acc, msgs...)
		}
		// 对象读完了还没凑够,继续下一个。最后一轮不置 hasMore。
		if i == len(objs)-1 {
			break
		}
	}

	hasMore, err := e.hasMoreCold(ctx, tk, acc)
	if err != nil {
		return nil, false, err
	}
	return acc, hasMore, nil
}

// objects 取本次要读的归档对象,已按「从新到老」(BACKWARD)或
// 「从老到新」(FORWARD)排好。
func (e *Exporter) objects(ctx context.Context, tk Task) ([]coldObject, error) {
	var sql string
	if tk.Direction == DirBackward {
		sql = `SELECT from_seq, to_seq, object_key FROM conv_msg_cold_index
			WHERE conv_id=$1 AND from_seq < $2
			ORDER BY to_seq DESC LIMIT $3`
	} else {
		sql = `SELECT from_seq, to_seq, object_key FROM conv_msg_cold_index
			WHERE conv_id=$1 AND to_seq > $2
			ORDER BY from_seq ASC LIMIT $3`
	}
	anchor := tk.AnchorSeq
	if anchor <= 0 {
		// anchor=0 是「从冷区边界开始」:BACKWARD 取全部,FORWARD 也取全部。
		// 用极值把它变成「无下界/无上界」,避免在 SQL 里写两个分支。
		if tk.Direction == DirBackward {
			anchor = 1<<62 - 1
		} else {
			anchor = -1
		}
	}
	rows, err := e.pool.Query(ctx, sql, tk.ConvID, anchor, maxObjects)
	if err != nil {
		return nil, fmt.Errorf("archive: 查归档对象: %w", err)
	}
	defer rows.Close()
	var out []coldObject
	for rows.Next() {
		var o coldObject
		if err := rows.Scan(&o.from, &o.to, &o.key); err != nil {
			return nil, err
		}
		out = append(out, o)
	}
	return out, rows.Err()
}

type coldObject struct {
	from, to int64
	key      string
}

func (e *Exporter) readObject(ctx context.Context, key string) ([]seqmsg.Message, error) {
	rc, err := e.blob.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()

	zr, err := zstd.NewReader(rc)
	if err != nil {
		return nil, fmt.Errorf("archive: 解压 %s: %w", key, err)
	}
	defer zr.Close()

	var out []seqmsg.Message
	if err := readJSONL(zr, func(m seqmsg.Message) error {
		out = append(out, m)
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

func filterDirection(msgs []seqmsg.Message, dir int16, anchor int64) []seqmsg.Message {
	if anchor <= 0 {
		return msgs
	}
	out := msgs[:0]
	for _, m := range msgs {
		if (dir == DirBackward && m.Seq < anchor) || (dir == DirForward && m.Seq > anchor) {
			out = append(out, m)
		}
	}
	return out
}

// hasMoreCold 判断本次导出之外是否还有更冷的数据。
//
// 用一次 EXISTS 点查而不是靠「对象没读完」推断:后者在 limit 刚好等于
// 某个对象末尾时会误报 true,客户端会多建一个返回空结果的任务。
func (e *Exporter) hasMoreCold(ctx context.Context, tk Task, acc []seqmsg.Message) (bool, error) {
	if len(acc) == 0 {
		return false, nil
	}
	var sql string
	var probe int64
	if tk.Direction == DirBackward {
		sql = `SELECT EXISTS(SELECT 1 FROM conv_msg_cold_index WHERE conv_id=$1 AND from_seq < $2)`
		probe = acc[0].Seq
	} else {
		sql = `SELECT EXISTS(SELECT 1 FROM conv_msg_cold_index WHERE conv_id=$1 AND to_seq > $2)`
		probe = acc[len(acc)-1].Seq
	}
	var more bool
	if err := e.pool.QueryRow(ctx, sql, tk.ConvID, probe).Scan(&more); err != nil {
		return false, fmt.Errorf("archive: 判断是否有更冷数据: %w", err)
	}
	return more, nil
}

func (e *Exporter) markReady(ctx context.Context, tk Task, msgs []seqmsg.Message, size, first, last int64, hasMore bool, key string) error {
	_, err := e.tasks.MarkReady(ctx, tk.ID, ReadyResult{
		ObjectKey: key, Rows: int64(len(msgs)), Bytes: size,
		FirstSeq: first, LastSeq: last, HasMore: hasMore,
	})
	if err != nil {
		return err
	}
	e.log.Info("导出就绪", "task", tk.ID, "conv", tk.ConvID, "rows", len(msgs), "bytes", size, "more", hasMore)
	return nil
}

// failTask 是终态失败:参数错误、权限拒绝、冷数据已过期。重试没有意义。
func (e *Exporter) failTask(ctx context.Context, tk Task, reason string) error {
	_, err := e.pool.Exec(ctx,
		`UPDATE conv_msg_cold_export SET status=$2, error=$3, updated_at=$4 WHERE task_id=$1`,
		tk.ID, StatusFailed, reason, time.Now().UnixMilli())
	if err != nil {
		return fmt.Errorf("archive: 标记失败: %w", err)
	}
	e.log.Warn("导出失败", "task", tk.ID, "conv", tk.ConvID, "reason", reason, "attempts", tk.Attempts)
	return nil
}

// retryLater 把任务退回队列,或者在上限之后转成终态失败。
//
// 退回 PENDING 而不是留在 RUNNING:留在 RUNNING 要等租约过期才重新可抢(5 分钟),
// 而大多数失败(对象存储抖动)几秒后就能好。退避由 claim 里的
// attempts*30s 保证,不会变成忙轮询。
func (e *Exporter) retryLater(ctx context.Context, tk Task, cause error) error {
	if tk.Attempts >= maxAttempts {
		if err := e.failTask(ctx, tk, cause.Error()); err != nil {
			return err
		}
		return cause
	}
	_, err := e.pool.Exec(ctx,
		`UPDATE conv_msg_cold_export SET status=$2, error=$3, updated_at=$4 WHERE task_id=$1`,
		tk.ID, StatusPending, cause.Error(), time.Now().UnixMilli())
	if err != nil {
		return fmt.Errorf("archive: 退回任务: %w", err)
	}
	e.log.Warn("导出重试", "task", tk.ID, "attempts", tk.Attempts, "err", cause)
	return nil
}
