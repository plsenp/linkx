package conv

import (
	"context"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/deliver"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// Deliverer 是 relay 需要的投递能力。*ingress.Ingress 满足它。
//
// 接口定义在这里而不是实现方,和 ingress.Service 的做法一致:
// conv 不 import ingress,否则状态存储会和 Kafka/NATS 绑死。
type Deliverer interface {
	Send(ctx context.Context, m deliver.Outbound) (deliver.Result, error)
}

// OutboxStore 是 relay 需要的 outbox 能力。*Store 满足它。
//
// 定义成接口是为了让 relay 的单测不必拉起 PG:重试与幂等是这段代码最容易
// 错的地方,而它们的验证只需要一个内存里的队列。
type OutboxStore interface {
	// LoadUnsentOutbox 和 LoadUnsentOutboxByConv 都必须按 id 升序返回:
	// id 是唯一能保证写入顺序的值,同一会话的两次变更可能落在同一毫秒。
	LoadUnsentOutbox(ctx context.Context, batch int32) ([]OutboxRow, error)
	LoadUnsentOutboxByConv(ctx context.Context, convID string, batch int32) ([]OutboxRow, error)
	MarkOutboxSent(ctx context.Context, id int64, sentMS int64, seq int64) (bool, error)
	MarkOutboxFailed(ctx context.Context, id int64, reason string, nextAttemptMS int64) (bool, error)
	MarkOutboxDead(ctx context.Context, id int64, reason string, deadMS int64) (bool, error)
	PruneOutbox(ctx context.Context, beforeMS, deadBeforeMS int64) (int64, error)
	// PendingOutboxCount 返回未投递+未死信的积压量与尝试次数总和,
	// 供 outbox_pending / outbox_attempts 指标。
	PendingOutboxCount(ctx context.Context) (pending, attempts int64, err error)
}

// RelayConfig 是 outbox relay 的依赖。
type RelayConfig struct {
	Store   OutboxStore
	Deliver Deliverer
	// Interval 是扫描间隔,默认 1s。它是事件通知延迟的上界。
	Interval time.Duration
	// Batch 是单次扫描的条数,默认 200。
	Batch int32
	// Retain 是已投递记录的保留期,默认 24h。至少要覆盖「最慢的一次补投」,
	// 否则一条长期失败的记录刚成功就被 prune 掉了。
	Retain time.Duration
	// MaxAttempts 是单条记录的重试上限,默认 10。达到上限后进死信:
	// 不再重试、不再挡住后面的记录,只保留一行供排查。
	MaxAttempts int32
	// BaseBackoff / MaxBackoff 是重试退避,默认 1s / 1min。
	// 退避不只是「别打爆下游」:next_attempt_ts 让扫描跳过这条记录,
	// 于是坏记录只占自己那一行,后面的会话继续投递。
	BaseBackoff time.Duration
	MaxBackoff  time.Duration
	// DeadRetain 是死信行的保留期,默认 7 天。太短会失去排查窗口,
	// 太长会让表随失败记录无限增长。
	DeadRetain time.Duration
	// DeliverTimeout 是单条记录投递的上限,默认 3s。
	//
	// 它是 relay 的「不死锁」保证:Run 用的是进程级 ctx(没有 deadline),
	// 如果 Deliverer 卡在等 seq 回复上(sequencer 挂了、NATS 丢了回复),
	// 没有这个上限,整个 relay 会永久停在这一条上,所有会话的事件都不再投递。
	// 超时按失败处理(记录留在 outbox,下一轮重试),下一轮从同一条开始。
	DeliverTimeout time.Duration
	Logger         *slog.Logger
}

// Relay 把 outbox 里的事件投递到 raw。
//
// 它是事务性 outbox 的消费端:状态变更与事件记录已经在一个事务里提交,
// 这里只负责把记录搬到 Kafka。搬失败就重试,不会丢 —— 这也是为什么
// 状态变更可以放心地不等 Kafka。
//
// 投递是幂等的:cmid 由 outbox id 派生,同一条记录重投多少次,
// sequencer 都只会分配一个 seq。所以「投递成功但标记失败」只会导致
// 一次多余的重投,不会产生两条消息。
type Relay struct {
	st             OutboxStore
	d              Deliverer
	interval       time.Duration
	batch          int32
	retain         time.Duration
	deliverTimeout time.Duration
	maxAttempts    int32
	baseBackoff    time.Duration
	maxBackoff     time.Duration
	deadRetain     time.Duration
	log            *slog.Logger

	dead     atomic.Int64
	failed   atomic.Int64
	pending  atomic.Int64
	attempts atomic.Int64
}

func NewRelay(cfg RelayConfig) *Relay {
	if cfg.Interval <= 0 {
		cfg.Interval = time.Second
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 200
	}
	if cfg.Retain <= 0 {
		cfg.Retain = 24 * time.Hour
	}
	if cfg.DeliverTimeout <= 0 {
		cfg.DeliverTimeout = 3 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 10
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = time.Minute
	}
	if cfg.DeadRetain <= 0 {
		cfg.DeadRetain = 7 * 24 * time.Hour
	}
	return &Relay{
		st:             cfg.Store,
		d:              cfg.Deliver,
		interval:       cfg.Interval,
		batch:          cfg.Batch,
		retain:         cfg.Retain,
		deliverTimeout: cfg.DeliverTimeout,
		maxAttempts:    cfg.MaxAttempts,
		baseBackoff:    cfg.BaseBackoff,
		maxBackoff:     cfg.MaxBackoff,
		deadRetain:     cfg.DeadRetain,
		log:            cfg.Logger,
	}
}

// Run 阻塞到 ctx 取消。取消后会做最后一次 drain:让已经在 outbox 里、
// 但还没投递的事件有一个立刻出去的机会,而不是等下次启动。
func (r *Relay) Run(ctx context.Context) error {
	t := time.NewTicker(r.interval)
	defer t.Stop()

	// prune 不需要每次扫描都做,按时间摊到大约每小时一次。
	pruneEvery := int(time.Hour / r.interval)
	if pruneEvery < 1 {
		pruneEvery = 1
	}
	ticks := 0

	for {
		select {
		case <-ctx.Done():
			// ctx 已经取消,最后一次 drain 要用独立 ctx,但要有上界,
			// 否则关停会卡在投递超时上。
			dctx, cancel := context.WithTimeout(context.Background(), 3*r.interval)
			r.drain(dctx, true)
			cancel()
			return nil
		case <-t.C:
			r.drain(ctx, false)
			ticks++
			if ticks%pruneEvery == 0 {
				r.prune(ctx)
			}
		}
	}
}

// DrainOnce 投递一轮,返回本轮尝试的条数。
//
// 给测试和运维用:出问题时想立刻补投一次,不必等下一个 tick。
func (r *Relay) DrainOnce(ctx context.Context) int {
	return r.drain(ctx, true)
}

// DeliverPending 立刻把 convID 所有未投递的事件推到 raw,返回尝试的条数。
//
// 同步投递的入口,由 Service 在状态事务提交后调用。它是「加人之后立刻
// 显示加入群聊」的依据 —— 事件在接口返回前就已经进了 raw、拿到了 seq,
// 不会被后面那条用户消息插到前面。
//
// 推的是「该会话全部未投递」而不是刚写的那一条:上一次投递失败时记录
// 留在 outbox 里,只推新的会让新事件先于旧事件进入时间线。按 id 升序
// 保证同会话的顺序。
//
// 它与定时扫描共享同一套记录,可能并发投同一条 —— cmid 由 outbox id
// 派生,重投只会拿回同一个 seq,不会产生两条消息。管理操作低频,
// 为此加锁不划算。
func (r *Relay) DeliverPending(ctx context.Context, convID string) int {
	rows, err := r.st.LoadUnsentOutboxByConv(ctx, convID, r.batch)
	if err != nil {
		if ctx.Err() == nil {
			r.log.Error("outbox load-by-conv failed", "conv", convID, "err", err)
		}
		return 0
	}
	n := 0
	for _, row := range rows {
		if ctx.Err() != nil {
			return n
		}
		n++
		if r.deliverOne(ctx, row) == deliverStop {
			// 只有关停会走到这里:ctx 已取消,继续投递没有意义。
			return n
		}
	}
	return n
}

// drain 循环取批直到取空或出错。shutdown 为 true 时只投一轮:
// 关停路径上不值得为了清空积压而无限循环。
func (r *Relay) drain(ctx context.Context, shutdown bool) int {
	// 每轮刷新一次积压 gauge。失败不影响投递,只是这一轮指标不更新。
	if n, attempts, err := r.st.PendingOutboxCount(ctx); err == nil {
		r.pending.Store(n)
		r.attempts.Store(attempts)
	} else if ctx.Err() == nil {
		r.log.Warn("outbox pending count failed", "err", err)
	}

	n := 0
	for {
		rows, err := r.st.LoadUnsentOutbox(ctx, r.batch)
		if err != nil {
			if ctx.Err() == nil {
				r.log.Error("outbox scan failed", "err", err)
			}
			return n
		}
		if len(rows) == 0 {
			return n
		}

		for _, row := range rows {
			if ctx.Err() != nil {
				return n
			}
			n++
			if r.deliverOne(ctx, row) == deliverStop {
				// 只有关停会走到这里:ctx 已取消,不再继续。
				return n
			}
		}

		if shutdown || len(rows) < int(r.batch) {
			return n
		}
	}
}

// deliverOutcome 决定本轮扫描是否继续。
//
// 失败不再按「永久/传输」分开处置:两类都记退避(next_attempt_ts)后继续
// 下一条 —— 退避让下一轮扫描跳过这条记录,坏记录与慢下游都不会再挡住
// 后面的会话。deliverStop 只保留给「调用方 ctx 已取消」(关停):
// 此时继续投递没有意义。
type deliverOutcome int

const (
	deliverContinue deliverOutcome = iota // 本条处理完,继续下一条
	deliverStop                           // 调用方 ctx 已取消(关停),本轮到此为止
)

func (r *Relay) deliverOne(ctx context.Context, row OutboxRow) deliverOutcome {
	evt := &convv1.ConvEvent{}
	if err := proto.Unmarshal(row.Payload, evt); err != nil {
		// payload 是我们自己刚写进 outbox 的,解不开说明写入逻辑有 bug。
		// 重试不会变好,所以打 Error 让 attempts 一路涨上去,便于发现。
		r.log.Error("outbox payload undecodable",
			"id", row.ID, "conv", row.ConvID, "attempts", row.Attempts, "err", err)
		r.fail(ctx, row, err.Error())
		return deliverContinue
	}

	// 已经定序过(投递成功过、但标记 sent 时失败):只需要补一次标记,
	// 绝不能重新 produce —— 否则同一个 cmid 在持久去重窗口外会拿到第二个 seq。
	if row.Seq > 0 {
		if err := r.markSent(ctx, row.ID, row.Seq); err != nil {
			r.log.Warn("outbox re-mark failed, will retry", "id", row.ID, "seq", row.Seq, "err", err)
		}
		return deliverContinue
	}

	// 单条投递必须有上限:调用方(Relay.Run)传的是进程级 ctx,没有 deadline。
	// 没有这一层,sequencer 挂掉时 Send 会永远等 seq 回复,整个 relay 停摆。
	dctx, cancel := context.WithTimeout(ctx, r.deliverTimeout)
	res, err := r.d.Send(dctx, deliver.Outbound{
		Kind:   deliver.KindConvEvent,
		Conv:   row.ConvID,
		Sender: strconv.FormatInt(evt.GetActorUid(), 10),
		Cmid:   EventCmid(row.ID),
		Body:   row.Payload,
	})
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			// 关停:不记退避也不继续,留给下次启动。
			return deliverStop
		}
		r.log.Warn("outbox delivery failed, will retry",
			"id", row.ID, "conv", row.ConvID, "attempts", row.Attempts,
			"timeout", r.deliverTimeout, "err", err)
		// 记退避并**继续**下一条:退避让扫描跳过这条记录,坏记录不会再
		// 挡住后面的会话(这是 CV-01 的核心修复)。原来返回 deliverStop
		// 会让一条坏记录把整个 outbox 停摆。
		r.fail(ctx, row, err.Error())
		return deliverContinue
	}

	// sequencer 明确判定畸形(Invalid=true,Seq=0)。绝不能以 seq=0 标记
	// sent —— 那是把事件静默丢弃。按永久失败处理:记退避,到上限后进死信
	// (有 Error 日志与指标),而不是继续假装成功。
	//
	// 当前不可达:relay 自产记录的 Conv/Sender/Cmid 恒非空,sequencer 只在
	// 这三项为空时回 Invalid。但字段一旦放宽这就是静默丢事件的缺口。
	if res.Invalid {
		r.fail(ctx, row, "sequencer rejected event as invalid (malformed)")
		return deliverContinue
	}

	// 标记成功用独立 ctx:Send 已经成功,不能因为 dctx 刚好到期就漏标。
	// 把 seq 一起记下来:下一次重投(如果标记失败)就能跳过 produce。
	if err := r.markSent(ctx, row.ID, res.Seq); err != nil {
		// 消息已经进了 raw。标记失败只会让它重投一次,幂等,不是故障。
		r.log.Warn("outbox mark-sent failed, will redeliver", "id", row.ID, "seq", res.Seq, "err", err)
	}
	return deliverContinue
}

// markSent 记投递结果。用独立 ctx:调用方 ctx 可能正好到期(超时就是失败原因),
// 拿它写库会立刻再失败一次。
func (r *Relay) markSent(ctx context.Context, id, seq int64) error {
	mctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	_, err := r.st.MarkOutboxSent(mctx, id, time.Now().UnixMilli(), seq)
	return err
}

// RelayStats 是 relay 的累计计数快照。
type RelayStats struct {
	// Dead 是累计进入死信的记录数。它 >0 说明有事件永久丢失,必须告警。
	Dead int64
	// Failed 是累计失败次数(含会重试的失败)。
	Failed int64
	// Pending 是最近一次扫描看到的未投递记录数(近似值,含退避中的)。
	Pending int64
	// Attempts 是积压记录累计尝试次数(重试压力的度量)。
	Attempts int64
}

// Stats 返回累计计数,供监控采集。
func (r *Relay) Stats() RelayStats {
	return RelayStats{
		Dead:     r.dead.Load(),
		Failed:   r.failed.Load(),
		Pending:  r.pending.Load(),
		Attempts: r.attempts.Load(),
	}
}

// fail 记录一次失败:未超上限按指数退避安排下一次重试,超限转死信。
//
// 用独立 ctx:投递失败往往就是 ctx 到期,拿它去写库会立刻再失败一次。
func (r *Relay) fail(ctx context.Context, row OutboxRow, reason string) {
	wctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	r.failed.Add(1)
	attempts := row.Attempts + 1
	if r.maxAttempts > 0 && attempts >= r.maxAttempts {
		ok, err := r.st.MarkOutboxDead(wctx, row.ID, reason, time.Now().UnixMilli())
		if err != nil {
			r.log.Error("outbox mark-dead failed", "id", row.ID, "err", err)
			return
		}
		if ok {
			r.dead.Add(1)
			// 死信必须有 Error 级信号:一条事件永久丢失,不能只靠翻表发现。
			r.log.Error("outbox record moved to dead letter",
				"id", row.ID, "conv", row.ConvID, "attempts", attempts, "err", reason)
		}
		return
	}

	next := time.Now().Add(r.backoff(attempts)).UnixMilli()
	if _, err := r.st.MarkOutboxFailed(wctx, row.ID, reason, next); err != nil {
		r.log.Error("outbox mark-failed failed", "id", row.ID, "err", err)
	}
}

// backoff 返回第 attempts 次失败后的退避时长:base * 2^(attempts-1),封顶 max。
func (r *Relay) backoff(attempts int32) time.Duration {
	if attempts <= 1 {
		return r.baseBackoff
	}
	d := r.baseBackoff
	for i := int32(1); i < attempts; i++ {
		d *= 2
		if d >= r.maxBackoff {
			return r.maxBackoff
		}
	}
	return d
}

func (r *Relay) prune(ctx context.Context) {
	now := time.Now()
	before := now.Add(-r.retain).UnixMilli()
	deadBefore := now.Add(-r.deadRetain).UnixMilli()
	n, err := r.st.PruneOutbox(ctx, before, deadBefore)
	if err != nil {
		r.log.Error("outbox prune failed", "err", err)
		return
	}
	if n > 0 {
		r.log.Info("outbox pruned", "rows", n)
	}
}

// EventCmid 由 outbox id 派生幂等键。同一个 id 永远是同一个 cmid,
// 这是「重复投递不会产生两条消息」的全部依据。
func EventCmid(id int64) string {
	return "evt-" + strconv.FormatInt(id, 10)
}
