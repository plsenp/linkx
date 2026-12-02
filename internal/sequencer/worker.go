package sequencer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultDeliveryTimeout 是 kafka-seq produce 的交付上限默认值,与
// kgo.RecordDeliveryTimeout 配对使用。见 Config.DedupWindow 的下界约束。
const DefaultDeliveryTimeout = 30 * time.Second

// StageObserver 观测定序处理的阶段耗时。接口放本包,不让埋点引入指标依赖。
type StageObserver interface {
	Observe(stage string, d time.Duration)
}

// 阶段名是指标标签的取值,不允许改名(告警/面板按它们筛选)。
const (
	StagePrefetch = "prefetch" // 只读查询(LoadConvSeq/去重段)
	StageProcess  = "process"  // 本批记录的处理(分配 seq + emit 调用)
	StageSnapshot = "snapshot" // 快照落库
	StageTotal    = "total"    // 整批处理
	// StageRawAge 是「Kafka 记录时间戳 → worker 开始处理」的延迟:包含
	// poll 拉取、dispatch 队列排队。它是 reply 等待里最大的盲区。
	StageRawAge = "raw_age"
	// StageEmitAck 是「emit 到 kafka-seq → produce ack 回调」的延迟:
	// process 阶段只测了 emit 调用本身,真正的 produce 等待在这里。
	StageEmitAck = "emit_ack"
	// StageReply 是 onAck 里发布 NATS 回复的耗时(本地 publish,通常很小)。
	StageReply = "reply"
)

type Config struct {
	Partition        int32
	DedupWindow      time.Duration // 默认 5m;下界见 setDefaults
	SnapshotInterval time.Duration // 默认 4s
	ShutdownTimeout  time.Duration // 优雅退出时最终快照的时限,默认 10s
	PersistTimeout   time.Duration // 单次 PG 快照事务时限,默认 15s
	MaxConvs         int           // 内存中会话状态上限,默认 1<<20
	QueueBatches     int           // poller 到 worker 的队列容量(批数),默认 256
	// QueueMaxBytes 是队列中积压 raw 批次的字节上限,默认 256MiB。
	// 按批数限流在「少量大批次」时失效:QueueBatches×4MiB 才是真实内存
	// 上界,而这个上界以前只写在 README 里。>0 时 dispatch 同时按字节暂停
	// 拉取;<=0 退回纯批数限流(兼容旧配置)。
	QueueMaxBytes int64
	// MaxPendingEntries 是「待持久化条目」的硬上限,默认 200 万。
	//
	// 待持久化 = 自上次快照以来新增的去重条目 + 事件去重条目 + 脏会话。
	// 快照持续失败时它们只增不减(失败会把旧条目回灌),PG 抖动十分钟就能
	// 吃光内存。达到上限后 Worker 停止消费、等待快照成功,把背压经 dispatch
	// 队列传回 Kafka —— 内存有界,进程不会 OOM。
	MaxPendingEntries int
	// Observer 观测批处理阶段(prefetch/process/total)与快照耗时;nil = 关闭。
	Observer StageObserver
	// EventDedupRetain 是非用户记录持久去重表的保留期,默认 7 天。
	//
	// 它必须大于 outbox 的重试地平线(conv_outbox 的 Retain 默认 24h):
	// 一条投递成功但没标记 sent 的事件,重投可能发生在数小时之后;超过保留期
	// 才重投时,持久去重已删,仍可能拿到第二个 seq。这是运维事故(attempts
	// 长期不归零),不是设计允许的常态。
	EventDedupRetain time.Duration

	// DeliveryTimeout 是 produce 的交付上限(kgo.RecordDeliveryTimeout),默认 30s。
	//
	// 它约束 DedupWindow 的下界:未 ack 的去重条目一旦被窗口淘汰,onAck 里的
	// markAcked 就找不到它,同一 cmid 的重试会被当成新消息、拿到第二个 seq。
	// DedupWindow 必须覆盖「produce 从发出到回调」的最长耗时,当前取 2x 余量。
	DeliveryTimeout time.Duration
	Logger          *slog.Logger
}

func (c *Config) setDefaults() {
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
	if c.DeliveryTimeout <= 0 {
		c.DeliveryTimeout = DefaultDeliveryTimeout
	}
	if c.DedupWindow <= 0 {
		c.DedupWindow = 5 * time.Minute
	}
	if min := 2 * c.DeliveryTimeout; c.DedupWindow < min {
		c.Logger.Warn("dedup window is shorter than produce delivery budget, raising it",
			"configured", c.DedupWindow, "raised_to", min, "delivery_timeout", c.DeliveryTimeout)
		c.DedupWindow = min
	}
	if c.EventDedupRetain <= 0 {
		c.EventDedupRetain = 7 * 24 * time.Hour
	}
	if c.SnapshotInterval <= 0 {
		c.SnapshotInterval = 4 * time.Second
	}
	if c.ShutdownTimeout <= 0 {
		c.ShutdownTimeout = 10 * time.Second
	}
	if c.PersistTimeout <= 0 {
		c.PersistTimeout = 15 * time.Second
	}
	if c.MaxConvs <= 0 {
		c.MaxConvs = 1 << 20
	}
	if c.QueueBatches <= 0 {
		c.QueueBatches = 256
	}
	if c.QueueMaxBytes == 0 {
		c.QueueMaxBytes = 256 << 20
	}
	if c.MaxPendingEntries <= 0 {
		// 200 万条约 150-200MB(去重条目 ~74B + 脏会话 ~100B),是「扛住
		// 一次 PG 抖动」与「单进程内存可控」之间的折中。按分区算,64 分区
		// 满载是 64×200MB,所以生产应按进程内存预算调小(见启动日志)。
		c.MaxPendingEntries = 2_000_000
	}
}

type Stats struct {
	Processed        int64
	Duplicates       int64
	Invalid          int64
	Snapshots        int64
	SnapshotFailures int64
	// EventDedupErrors 是持久去重表查询失败次数。
	// 大于 0 说明某批次退化为「只靠内存窗口」,跨窗口重投可能重复分配 seq —— 需要告警。
	EventDedupErrors int64
	DedupEntries     int // 去重表当前条目数,正常应在窗口内的消息量级
	Inflight         int // 已 emit 但未被 kafka-seq 确认的记录数
	// PendingEntries 是待持久化条目数(去重新增 + 事件新增 + 脏会话)。
	// 持续接近 MaxPendingEntries 说明快照跟不上,下一步就是背压。
	PendingEntries int
	// Backpressure 是触发背压(达到硬上限并停止消费)的累计次数。
	Backpressure int64
}

type conv struct {
	id       string
	last     int64
	dirty    bool // 有未提交到 PG 的变化
	inflight bool // 正在被某次快照事务持久化
}

type pendingSnap struct {
	offset  int64
	convs   []*conv
	entries []dedupEntry
	events  []EventDedup
}

type persistResult struct {
	p   *pendingSnap
	err error
}

// pendingKey 用「去重键 + 序号」定位等待者,不能只用 dedupKey。
//
// 同一个 cmid 在窗口过期后会被当作新消息、拿到新的 seq,并覆盖 dedup 表里同 key
// 的条目;此时旧 seq 的 produce 回调若后到,只按 key 取等待者就会把新记录的
// 重试一并回复成旧 seq。按 seq 区分后,每条 ack 只兑现它自己那一轮的等待者。
type pendingKey struct {
	k   dedupKey
	seq int64
}

// Worker 负责一个 raw 分区。Run 内部是单 goroutine,会话状态无需加锁;
// 只有 dedup 表、pending 与失败状态会被 produce 回调并发访问,由 mu 保护。
type Worker struct {
	cfg       Config
	log       *slog.Logger
	st        Store
	sink      Sink
	rep       Replier
	claim     Claim
	windowMs  int64
	evtRetain int64
	in        chan []RawRecord

	// ---- 仅 Run goroutine 访问 ----
	nextOff      int64 // 下一条待处理的 raw offset
	nextTs       int64 // 单调时间包络
	committedOff int64 // 已确认提交到 PG 的检查点
	snapOff      int64 // 最近一次已发起快照的 offset
	persisting   bool
	convs        map[string]*conv
	dirty        []*conv
	dedupNew     []dedupEntry // 自上次快照以来新增的去重条目
	eventNew     []EventDedup // 自上次快照以来新分配 seq 的非用户记录
	// evtSeqs 是本批次的持久去重命中表,由 prefetch 填充、每批重建。
	// 只保留一个批次,避免为「7 天保留期」在内存里留全量映射。
	evtSeqs     map[EventKey]int64
	kbuf        []byte
	missSet     map[string]struct{}
	persistDone chan persistResult

	// pendingEntries 是 pendingCount 的原子快照:Stats 由监控 goroutine 读,
	// 而 len(dedupNew) 等 slice 只在 Run goroutine 里改,直接读会 data race。
	pendingEntries atomic.Int64
	backpressure   atomic.Int64
	queueBytes     atomic.Int64
	observer       StageObserver

	// ---- 受 mu 保护 ----
	mu        sync.Mutex
	cond      *sync.Cond
	dedup     *dedupTable
	pending   map[pendingKey][]string // 原消息尚未 ack 时到来的重试,等 ack 后回复
	nInflight int
	failErr   error
	failCh    chan struct{}

	skipFinal                                        atomic.Bool
	failing                                          atomic.Bool // failErr 已设置,供批内逐条短路
	processed, duplicates, invalid, snaps, snapFails atomic.Int64
	evtDedupErrs                                     atomic.Int64
}

func NewWorker(cfg Config, claim Claim, st Store, sink Sink, rep Replier) *Worker {
	cfg.setDefaults()
	w := &Worker{
		cfg:          cfg,
		observer:     cfg.Observer,
		log:          cfg.Logger.With("partition", cfg.Partition, "epoch", claim.Epoch),
		st:           st,
		sink:         sink,
		rep:          rep,
		claim:        claim,
		windowMs:     cfg.DedupWindow.Milliseconds(),
		evtRetain:    cfg.EventDedupRetain.Milliseconds(),
		in:           make(chan []RawRecord, cfg.QueueBatches),
		nextOff:      claim.RawOffset,
		nextTs:       claim.RawTs,
		committedOff: claim.RawOffset,
		snapOff:      claim.RawOffset,
		convs:        make(map[string]*conv),
		missSet:      make(map[string]struct{}),
		persistDone:  make(chan persistResult, 1),
		dedup:        newDedupTable(),
		evtSeqs:      make(map[EventKey]int64),
		pending:      make(map[pendingKey][]string),
		failCh:       make(chan struct{}, 1),
	}
	w.cond = sync.NewCond(&w.mu)
	return w
}

// In 是 poller 投递批次的通道。批内 offset 必须连续,批间必须按序。
func (w *Worker) In() chan<- []RawRecord { return w.in }

// QueueBytes 返回队列中积压批次的字节数(近似:发送与消费之间有时间差)。
func (w *Worker) QueueBytes() int64 { return w.queueBytes.Load() }

// AddQueueBytes 由 poller 在把批次放进队列后调用;消费侧在 Run 里扣减。
func (w *Worker) AddQueueBytes(n int64) { w.queueBytes.Add(n) }

// Cfg 返回 worker 的配置副本(只读用途:runner 的限流判断要读 QueueMaxBytes)。
func (w *Worker) Cfg() Config { return w.cfg }

// SkipFinalSnapshot 用于分区丢失(OnPartitionsLost)场景:不再尝试最终快照。
func (w *Worker) SkipFinalSnapshot() { w.skipFinal.Store(true) }

func (w *Worker) Stats() Stats {
	// 去重表与在途数需要锁;监控侧按秒级采样,这个开销无所谓。
	w.mu.Lock()
	dedupEntries, inflight := len(w.dedup.m), w.nInflight
	w.mu.Unlock()
	return Stats{
		Processed:        w.processed.Load(),
		Duplicates:       w.duplicates.Load(),
		Invalid:          w.invalid.Load(),
		Snapshots:        w.snaps.Load(),
		SnapshotFailures: w.snapFails.Load(),
		EventDedupErrors: w.evtDedupErrs.Load(),
		DedupEntries:     dedupEntries,
		Inflight:         inflight,
		PendingEntries:   int(w.pendingEntries.Load()),
		Backpressure:     w.backpressure.Load(),
	}
}

// pendingCount 返回待持久化条目数(Run goroutine 内调用)。
func (w *Worker) pendingCount() int {
	return len(w.dedupNew) + len(w.eventNew) + len(w.dirty)
}

// refreshPending 刷新原子快照。只在 Run goroutine 内、修改完三组切片后调用。
func (w *Worker) refreshPending() {
	w.pendingEntries.Store(int64(w.pendingCount()))
}

// waitPendingBelow 在待持久化状态达到硬上限时停止消费,等待快照把水位降下来。
//
// 快照持续失败时 onPersisted 会把条目回灌,这里会一直等下去 —— 这正是背压:
// 消费停止 → dispatch 队列填满 → 分区被 pause → broker 上积压。内存有界,
// 进程不会 OOM;PG 恢复后快照成功,循环自动退出。
func (w *Worker) waitPendingBelow(ctx context.Context) error {
	if w.pendingCount() < w.cfg.MaxPendingEntries {
		return nil
	}
	w.backpressure.Add(1)
	w.log.Warn("pending state reached hard limit, pausing consumption for backpressure",
		"pending", w.pendingCount(), "limit", w.cfg.MaxPendingEntries,
		"snapshot_failures", w.snapFails.Load())
	for w.pendingCount() >= w.cfg.MaxPendingEntries {
		// 必须主动触发快照:Run 卡在这个循环里时 tick 分支不会执行,而周期
		// 快照只在 tick 里触发 —— 只等 persistDone 会死锁(等一个永远不会
		// 开始的快照)。
		if !w.persisting {
			if err := w.trySnapshot(ctx); err != nil {
				return err
			}
			if !w.persisting {
				// 没有可快照的数据(理论上 pending 超限时不会发生):
				// 短等一轮再检查,避免忙等。
				select {
				case <-time.After(100 * time.Millisecond):
					continue
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		}
		select {
		case res := <-w.persistDone:
			failed := res.err != nil
			if err := w.onPersisted(res); err != nil {
				return err
			}
			if failed {
				// 快照失败:按周期退避后再试,避免 PG 故障时打成紧循环。
				select {
				case <-time.After(w.cfg.SnapshotInterval):
				case <-ctx.Done():
					return ctx.Err()
				}
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	w.log.Info("pending state below limit, consumption resumes",
		"pending", w.pendingCount(), "limit", w.cfg.MaxPendingEntries)
	return nil
}

// readRetry 对只读查询做有限退避重试(最多 3 次,50ms/200ms)。
//
// 只读查询失败原来是 fatal:一次瞬时抖动(连接重置/主备切换)就让整个分区
// 重启,而 64 个分区一起重启会把 PG 再打一遍。它们没有副作用,重试是安全的;
// 只有 ctx 取消才应当放弃(SQ-04)。
func readRetry(ctx context.Context, log *slog.Logger, what string, fn func(context.Context) error) error {
	var backoff time.Duration
	for attempt := 1; ; attempt++ {
		err := fn(ctx)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt >= 3 {
			return fmt.Errorf("%s: %w", what, err)
		}
		if backoff == 0 {
			backoff = 50 * time.Millisecond
		} else {
			backoff *= 4
		}
		log.Warn("read-only query failed, retrying", "what", what, "attempt", attempt, "in", backoff, "err", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Run 阻塞直到 ctx 取消(优雅退出,返回 nil)或发生必须放弃分区的错误。
// 任何非 nil 返回都意味着:调用方必须丢弃本 Worker 的全部内存状态,
// 重新 Claim 并从检查点重放,绝不能跳过任何一条。
func (w *Worker) Run(ctx context.Context) error {
	if err := readRetry(ctx, w.log, "load dedup", w.loadDedup); err != nil {
		if ctx.Err() != nil {
			return nil // 关停/revoke 期间取消:不是故障
		}
		return err
	}
	tick := time.NewTicker(w.cfg.SnapshotInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			w.shutdown()
			return nil
		case <-w.failCh:
			return w.failure() // 放弃:不做快照
		case res := <-w.persistDone:
			if err := w.onPersisted(res); err != nil {
				return err
			}
		case batch := <-w.in:
			w.queueBytes.Add(-BatchBytes(batch))
			// ctx 已取消时立刻退出,不再消费队列。revoke 期间 channel 里可能积压
			// 上百批,逐批处理会把 revoke 回调拖过 rebalance 超时(ShutdownTimeout
			// 只约束最终快照,不约束这个循环)。这些批次的 offset 不在快照里,
			// 新 owner 会从检查点重读,丢弃是安全的。
			if ctx.Err() != nil {
				w.shutdown()
				return nil
			}
			// 待持久化状态达到硬上限时先等快照降水位(背压回 Kafka),
			// 而不是继续吃批次把内存撑爆。
			if err := w.waitPendingBelow(ctx); err != nil {
				return w.exit(ctx, err)
			}
			if err := w.handleBatch(ctx, batch); err != nil {
				return w.exit(ctx, err)
			}
			w.refreshPending()
		case <-tick.C:
			if err := w.trySnapshot(ctx); err != nil {
				return w.exit(ctx, err)
			}
		}
	}
}

func (w *Worker) exit(ctx context.Context, err error) error {
	// ErrFenced / ErrConvSeqConflict 是「本实例已不是可信写者」,即使进程正在
	// 关停也要把错误透出去:它们说明状态已经分叉,静默退出会让下一次启动
	// 从错误的状态继续。
	if ctx.Err() != nil && !errors.Is(err, ErrFenced) && !errors.Is(err, ErrConvSeqConflict) {
		w.shutdown()
		return nil
	}
	return err
}

func (w *Worker) loadDedup(ctx context.Context) error {
	// 时间包络单调不降,所以未来任何记录的命中都只可能落在 ts >= RawTs - window。
	segs, err := w.st.LoadDedupSegs(ctx, w.cfg.Partition, w.claim.RawTs-w.windowMs)
	if err != nil {
		return fmt.Errorf("load dedup segments: %w", err)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	n := 0
	for _, s := range segs {
		es, err := decodeEntries(s)
		if err != nil {
			return err
		}
		for _, e := range es {
			if e.Ts < w.claim.RawTs-w.windowMs {
				continue
			}
			w.dedup.put(e.Key, dedupVal{seq: e.Seq, ts: e.Ts, acked: true}) // 只有已 ack 的才会被快照
			n++
		}
	}
	w.log.Info("dedup loaded", "segments", len(segs), "entries", n, "offset", w.claim.RawOffset)
	return nil
}

func (w *Worker) handleBatch(ctx context.Context, batch []RawRecord) error {
	start := time.Now()
	if w.observer != nil {
		defer func() { w.observer.Observe(StageTotal, time.Since(start)) }()
	}
	if err := w.failure(); err != nil {
		return err
	}
	// rawAge 取批内首条:批是顺序处理的,首条最老,它的年龄就是「这条记录
	// 等了我多久」。TsMillis 是 Kafka 的 LogAppendTime,所以这个值包含
	// broker 内排队 + poll 拉取 + dispatch 队列等待 —— reply 延迟里最大的
	// 盲区就在这里。
	if w.observer != nil && len(batch) > 0 {
		w.observer.Observe(StageRawAge, time.Since(time.UnixMilli(batch[0].TsMillis)))
	}
	prefetchStart := time.Now()
	if err := w.prefetch(ctx, batch); err != nil {
		return err
	}
	if w.observer != nil {
		w.observer.Observe(StagePrefetch, time.Since(prefetchStart))
	}
	processStart := time.Now()
	for i := range batch {
		// produce 失败后必须停止 emit 本批剩余记录。否则这些 (conv, seq) 会被写进
		// kafka-seq,而 Worker 随即退出、检查点回退,重放时再写一遍 —— 净效果是
		// 多出一批必然被覆盖的记录。README 不变量 #2 要求的是"整体放弃"。
		//
		// 这里用 atomic 读,窗口是上一条 emit 到这一条循环开始;更细的窗口无法
		// 消除:emit 不能持 mu(done 可能同步回调),所以失败检测与 emit 之间
		// 必然存在竞态。残余部分由下游 (conv_id, seq) 唯一索引吸收。
		if w.failing.Load() {
			return w.failure()
		}
		r := &batch[i]
		if r.Offset != w.nextOff {
			// raw 被截断(保留期过短)、topic 重建或消费者重置都会走到这里:
			// 这是数据丢失级别的告警,不能静默继续。
			return fmt.Errorf("raw offset gap: expected %d, got %d", w.nextOff, r.Offset)
		}
		w.nextOff = r.Offset + 1
		// 时间包络:broker 时钟回拨时不倒退,保证窗口判断单调且可重放。
		if r.TsMillis > w.nextTs {
			w.nextTs = r.TsMillis
		}
		if err := w.process(r); err != nil {
			return err
		}
	}
	if w.observer != nil {
		w.observer.Observe(StageProcess, time.Since(processStart))
	}
	w.mu.Lock()
	w.dedup.evict(w.nextTs - w.windowMs)
	w.mu.Unlock()
	w.evictConvs()
	w.refreshPending()
	return nil
}

// prefetch 在批开始前做两件事:
//
//  1. 把批内缓存未命中的会话一次查回来,避免热路径逐条查 PG(缓存未命中的
//     会话一定是"干净且已持久化"的,所以 PG 里的值就是最新值);
//  2. 把批内**非用户记录**(kind != "")的持久去重键一次查回来。
//
// 第 2 步是 outbox 无界重试的正确性依赖:内存去重只保留一个窗口,而一条
// 「投递成功但没标记 sent」的事件可能几分钟后才重投。把命中表限制在**单个批次**
// 内,是为了不必为 7 天保留期在内存里留全量映射,同时保持每批一次查询。
// 纯用户消息批次(kind 全为空)不会多打这一次 PG。
func (w *Worker) prefetch(ctx context.Context, batch []RawRecord) error {
	var miss []string
	for i := range batch {
		id := batch[i].Conv
		if id == "" {
			continue
		}
		if _, ok := w.convs[id]; ok {
			continue
		}
		if _, ok := w.missSet[id]; ok {
			continue
		}
		w.missSet[id] = struct{}{}
		miss = append(miss, id)
	}
	if len(miss) > 0 {
		clear(w.missSet)
		var got map[string]int64
		ids := miss
		err := readRetry(ctx, w.log, "load conv seq", func(c context.Context) error {
			var lerr error
			got, lerr = w.st.LoadConvSeq(c, ids)
			return lerr
		})
		if err != nil {
			if ctx.Err() != nil {
				return nil // 关停中:让 Run 的取消分支处理
			}
			return err
		}
		for _, id := range miss {
			w.convs[id] = &conv{id: id, last: got[id]} // 不存在即 0
		}
	}

	// 持久去重:只查本批的非用户记录。
	clear(w.evtSeqs)
	var (
		evtKeys []EventKey
		kbuf    []byte
	)
	for i := range batch {
		r := &batch[i]
		if r.Kind == "" || r.Conv == "" || r.Sender == "" || r.ClientMsgID == "" {
			continue
		}
		k, next := makeKey(kbuf[:0], r.Conv, r.Sender, r.ClientMsgID)
		kbuf = next
		evtKeys = append(evtKeys, k)
	}
	if len(evtKeys) > 0 {
		got, err := w.st.LoadEventDedup(ctx, evtKeys)
		if err != nil {
			// 降级而不是放弃分区:去重查询失败只会让「跨窗口的重投」拿到第二个
			// seq(可观测的重复事件),而把整个分区停掉会让写路径在 PG 抖动时
			// 整体不可用 —— 两者代价不对称。计数 + Error 日志,由告警兜底。
			w.evtDedupErrs.Add(1)
			w.log.Error("event dedup load failed, falling back to in-memory window",
				"partition", w.cfg.Partition, "events", len(evtKeys), "err", err)
			return nil
		}
		for k, seq := range got {
			w.evtSeqs[k] = seq
		}
	}
	return nil
}

// process 必须是 raw 记录与当前状态的纯函数:不读墙钟、不用随机数。
func (w *Worker) process(r *RawRecord) error {
	if r.Conv == "" || r.Sender == "" || r.ClientMsgID == "" {
		// 畸形记录:确定性地跳过(不占用 seq,因此不产生空洞)。
		w.invalid.Add(1)
		w.rep.Reply(r.Reply, Reply{Status: StatusInvalid})
		return nil
	}
	var k dedupKey
	k, w.kbuf = makeKey(w.kbuf[:0], r.Conv, r.Sender, r.ClientMsgID)
	ts := w.nextTs

	w.mu.Lock()
	if v, ok := w.dedup.get(k, ts, w.windowMs); ok {
		if !v.acked {
			// 原消息还没被 kafka-seq 确认:不能先回 seq,挂起等 ack。
			// 按 (key, 命中的 seq) 挂:同 key 可能已经被窗口外的新消息覆盖。
			pk := pendingKey{k, v.seq}
			w.pending[pk] = append(w.pending[pk], r.Reply)
			w.mu.Unlock()
			w.duplicates.Add(1)
			return nil
		}
		w.mu.Unlock()
		w.duplicates.Add(1)
		w.rep.Reply(r.Reply, Reply{Status: StatusOK, Seq: v.seq, Duplicate: true})
		return nil
	}
	// 内存窗口已经过期,但非用户记录还有持久去重:outbox 的重投可能发生在
	// 数分钟/数小时之后,命中就返回原 seq,绝不分配第二个。
	if r.Kind != "" {
		if seq, ok := w.evtSeqs[k]; ok {
			w.mu.Unlock()
			w.duplicates.Add(1)
			w.rep.Reply(r.Reply, Reply{Status: StatusOK, Seq: seq, Duplicate: true})
			return nil
		}
	}

	c := w.convs[r.Conv]
	if c == nil {
		w.mu.Unlock()
		return fmt.Errorf("conv %q not prefetched (bug)", r.Conv)
	}
	c.last++
	if !c.dirty {
		c.dirty = true
		w.dirty = append(w.dirty, c)
	}
	seq := c.last
	w.dedup.put(k, dedupVal{seq: seq, ts: ts})
	w.nInflight++
	w.mu.Unlock()

	w.dedupNew = append(w.dedupNew, dedupEntry{Key: k, Seq: seq, Ts: ts})
	if r.Kind != "" {
		// 记到本批命中表(同批里再出现同一 cmid 直接复用)并挂到快照上。
		w.evtSeqs[k] = seq
		w.eventNew = append(w.eventNew, EventDedup{Key: k, Seq: seq, Ts: ts})
	}
	w.processed.Add(1)

	reply := r.Reply
	// Emit 必须在锁外调用:done 可能被同步调用并重新获取 mu。
	emitAt := time.Now()
	w.sink.Emit(OutRecord{
		Partition:   w.cfg.Partition,
		Conv:        r.Conv,
		Seq:         seq,
		TsMillis:    ts,
		RawOffset:   r.Offset,
		Sender:      r.Sender,
		ClientMsgID: r.ClientMsgID,
		Kind:        r.Kind,
		Device:      r.Device,
		TraceParent: r.TraceParent,
		Body:        r.Body,
	}, func(err error) {
		if w.observer != nil {
			// emit_ack:从 emit 调用到 produce 回调 —— Kafka produce 的
			// 真实等待(含 broker 侧 batching/排队),失败路径也记录。
			w.observer.Observe(StageEmitAck, time.Since(emitAt))
		}
		w.onAck(k, seq, reply, err)
	})
	return nil
}

// onAck 在 produce 回调所在 goroutine 执行。
func (w *Worker) onAck(k dedupKey, seq int64, reply string, err error) {
	w.mu.Lock()
	w.nInflight--
	if err != nil {
		w.setFailLocked(fmt.Errorf("produce to kafka-seq failed: %w", err))
		w.cond.Broadcast()
		w.mu.Unlock()
		return
	}
	w.dedup.markAcked(k, seq)
	pk := pendingKey{k, seq}
	waiters := w.pending[pk]
	delete(w.pending, pk)
	w.cond.Broadcast()
	w.mu.Unlock()

	replyStart := time.Now()
	w.rep.Reply(reply, Reply{Status: StatusOK, Seq: seq})
	if w.observer != nil {
		w.observer.Observe(StageReply, time.Since(replyStart))
	}
	for _, s := range waiters {
		w.rep.Reply(s, Reply{Status: StatusOK, Seq: seq, Duplicate: true})
	}
}

func (w *Worker) setFailLocked(err error) {
	if w.failErr != nil {
		return
	}
	w.failErr = err
	w.failing.Store(true)
	select {
	case w.failCh <- struct{}{}:
	default:
	}
}

func (w *Worker) failure() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.failErr
}

// drain 等待所有已发出的 kafka-seq 记录被确认(只统计本 Worker 的记录,
// 不受其他分区 worker 的影响),并返回期间记录到的失败。
func (w *Worker) drain(ctx context.Context) error {
	stop := context.AfterFunc(ctx, func() {
		w.mu.Lock()
		w.cond.Broadcast()
		w.mu.Unlock()
	})
	defer stop()
	w.mu.Lock()
	defer w.mu.Unlock()
	for w.nInflight > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		w.cond.Wait()
	}
	return w.failErr
}

func (w *Worker) trySnapshot(ctx context.Context) error {
	if w.persisting || w.nextOff == w.snapOff {
		return nil
	}
	// 快照前必须排空流水线:否则快照 offset 会覆盖尚未 ack 的消息,崩溃后丢失。
	if err := w.drain(ctx); err != nil {
		return err
	}
	snap, p := w.buildSnapshot()
	w.persisting = true
	w.snapOff = snap.RawOffset

	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.PersistTimeout)
	go func() {
		defer cancel()
		snapStart := time.Now()
		err := w.st.Snapshot(pctx, snap)
		if w.observer != nil {
			w.observer.Observe(StageSnapshot, time.Since(snapStart))
		}
		w.persistDone <- persistResult{p: p, err: err} // 容量 1 且同时只有一个在途
	}()
	return nil
}

// buildSnapshot 只能在 Run goroutine 且 drain 之后调用:
// 此刻内存状态恰好等于 w.nextOff 处的状态。
func (w *Worker) buildSnapshot() (Snapshot, *pendingSnap) {
	convs := make([]ConvSeq, len(w.dirty))
	for i, c := range w.dirty {
		convs[i] = ConvSeq{ID: c.id, Last: c.last}
		c.dirty = false
		c.inflight = true
	}
	p := &pendingSnap{offset: w.nextOff, convs: w.dirty, entries: w.dedupNew, events: w.eventNew}
	w.dirty = nil
	w.dedupNew = nil
	w.eventNew = nil

	s := Snapshot{
		Partition:      w.cfg.Partition,
		Epoch:          w.claim.Epoch,
		RawOffset:      w.nextOff,
		RawTs:          w.nextTs,
		Convs:          convs,
		PruneBefore:    w.nextTs - w.windowMs,
		EventDedup:     p.events,
		EvtPruneBefore: w.nextTs - w.evtRetain,
	}
	if n := len(p.entries); n > 0 {
		s.DedupSeg = encodeEntries(p.entries)
		s.DedupMaxTs = p.entries[n-1].Ts
	}
	return s, p
}

func (w *Worker) onPersisted(res persistResult) error {
	w.persisting = false
	if res.err == nil {
		for _, c := range res.p.convs {
			c.inflight = false
		}
		w.committedOff = res.p.offset
		w.snaps.Add(1)
		return nil
	}
	if errors.Is(res.err, ErrFenced) || errors.Is(res.err, ErrConvSeqConflict) {
		// 两种都是「本实例不再是可信写者」:epoch 被推进,或者同一个 conv 的
		// seq 已被别的分区写过。重试没有意义,必须放弃分区。
		return res.err
	}
	// 普通失败(PG 抖动):状态放回待持久化队列,下个 tick 重试。
	// 期间 raw 继续处理;崩溃的代价只是多重放一段。
	w.snapFails.Add(1)
	w.log.Warn("snapshot failed, will retry", "err", res.err, "committed_offset", w.committedOff)
	for _, c := range res.p.convs {
		c.inflight = false
		if !c.dirty {
			c.dirty = true
			w.dirty = append(w.dirty, c)
		}
	}
	w.dedupNew = append(res.p.entries, w.dedupNew...)
	w.eventNew = append(res.p.events, w.eventNew...)
	w.snapOff = w.committedOff
	w.refreshPending()
	return nil
}

// shutdown 做尽力而为的最终快照,让下一任 owner 少重放一些。失败不影响正确性。
func (w *Worker) shutdown() {
	if w.skipFinal.Load() {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), w.cfg.ShutdownTimeout)
	defer cancel()
	if w.persisting {
		select {
		case res := <-w.persistDone:
			if err := w.onPersisted(res); err != nil {
				w.log.Warn("final snapshot skipped", "err", err)
				return
			}
		case <-ctx.Done():
			return
		}
	}
	if w.nextOff == w.committedOff {
		return
	}
	if err := w.drain(ctx); err != nil {
		w.log.Warn("final snapshot skipped: drain", "err", err)
		return
	}
	snap, _ := w.buildSnapshot()
	if err := w.st.Snapshot(ctx, snap); err != nil {
		// 最终快照失败通常是可接受的(PG 抖动/关停超时):下一任 owner 从旧
		// 检查点重放即可。但围栏类失败不能按「可接受」处理 —— 它说明本实例
		// 的状态已经和库分叉,必须留下能定位的错误日志。
		if errors.Is(err, ErrFenced) || errors.Is(err, ErrConvSeqConflict) {
			w.log.Error("final snapshot fenced, state diverged from PG", "err", err)
		} else {
			w.log.Warn("final snapshot failed", "err", err)
		}
		return
	}
	w.log.Info("final snapshot committed", "offset", snap.RawOffset)
}

// evictConvs 只淘汰"干净且已持久化"的会话,这样缓存未命中时 PG 的值一定是最新的。
//
// 单次最多扫描 8192 个候选,所以 MaxConvs 是软上限:如果大量会话同时处于 dirty
// (PG 慢、快照积压),内存会短暂超过配置值,等快照落地后下一批继续淘汰。
// 硬上限需要拒绝新会话,那是另一种取舍,当前不做。
func (w *Worker) evictConvs() {
	if len(w.convs) <= w.cfg.MaxConvs {
		return
	}
	target := w.cfg.MaxConvs * 9 / 10
	scanned := 0
	for id, c := range w.convs {
		if !c.dirty && !c.inflight {
			delete(w.convs, id)
		}
		if len(w.convs) <= target {
			return
		}
		scanned++
		if scanned >= 8192 {
			return
		}
	}
}
