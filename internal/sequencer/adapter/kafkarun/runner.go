// Package kafkarun 把 seq.Worker 接到 franz-go 上。
//
// 分区归属由消费组(静态成员 + cooperative-sticky)决定;
// 消费起点不使用组提交的 offset,而是完全由 PG 检查点决定。
//
// franz-go 的实际调用顺序是:OnPartitionsAssigned 先于 AdjustFetchOffsetsFn
// (拉取 offset 发生在 onAssigned 之后),两者都发生在该分区开始拉取之前。
// 因此 Claim(epoch++)不能绑定在其中任何一个回调上,而是做成按分区只执行一次的惰性操作
// (claimFor):谁先到谁来 Claim,另一个复用同一个结果。
//
//	OnPartitionsAssigned  → claimFor + 启动该分区的 Worker
//	AdjustFetchOffsetsFn  → claimFor + 把起点设为 claim.RawOffset
//	OnPartitionsRevoked   → 停止 Worker(含最终快照)并丢弃 claim,之后才放行给新 owner
//
// 兜底:如果起点没有按预期生效(例如 adjust 没有覆盖到该分区),
// Worker 的 raw offset 连续性检查会立刻失败,而不是静默从错误位置继续。
//
// 注意:franz-go 的 option 名称与回调签名是按 v1.x 写的,首次编译时请对照所用版本核对。
package kafkarun

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// Kafkarun 的内存/批量参数。导出它们是为了让进程装配层(seqrun)可以在启动
// 日志里算容量上界 —— 这些数字决定单进程最坏内存,配错了不会报错,只会在
// 压测/线上以 OOM 或过度驱逐的形式出现。
const (
	// FetchMaxPartitionBytes 是单分区一次 fetch 的字节上限。worker 的
	// 队列以"批"为单位积压,所以它是每分区缓冲的单位。
	FetchMaxPartitionBytes = 4 << 20
	// ProducerMaxBufferedBytes 是 kafka-seq producer 的发送缓冲上限
	// (records 上限之外的字节上限,防止 10 万条 × 64KB 打爆内存)。
	ProducerMaxBufferedBytes = 512 << 20
)

// verifyTimeout 是启动时校验分区元数据的总时限。
//
// 它同时覆盖「topic 还没建出来」这种正常的上线时序:建 topic 与起服务
// 通常是并行的,短暂重试比直接崩掉友好;但超过这个时限还看不到一致的分区
// 数,就说明是配置问题,必须失败得响。
const verifyTimeout = 20 * time.Second

type Config struct {
	Brokers        []string
	Group          string
	InstanceID     string // 静态成员 id,例如 pod 名;重启后保持分区归属,避免触发 rebalance
	RawTopic       string
	SeqTopic       string // 分区数必须与 RawTopic 相同(固定 64)
	SessionTimeout time.Duration
	// Partitions 是期望的分区数;0 表示只校验 raw 与 kafka-seq 一致。
	//
	// 生产建议显式设置(与 migrations/0002_seed_partitions.sql 的 64 一致)。
	// 为什么校验它:seq 的正确性依赖「一个 conv 只落一个分区」,而这条不变量
	// 由分区键 + partitioner + 分区数共同决定。前两者是代码,最后一个是运维
	// 状态 —— 它漂移时现有代码不会报错,只会安静地产生重复 seq。
	Partitions int
	// ProducerLinger 是写 kafka-seq 的 linger,0 = 不 linger。
	ProducerLinger time.Duration
	Worker         seq.Config // 模板,Partition 由 Runner 填充
}

type Runner struct {
	cfg   Config
	log   *slog.Logger
	store seq.Store
	rep   seq.Replier
	cons  *kgo.Client
	prod  *kgo.Client

	// OnFatal 在任何 Worker 因必须放弃分区的错误退出时调用。
	//
	// 未设置时 fatal 直接 panic。这是有意的,不是占位:Worker 退出后该分区的
	// 内存状态已不可信,但本实例仍然持有分区,后续批次只会被静默丢弃
	// (offset 不进检查点,而本进程不会再读)。只打日志等于把数据丢失伪装成
	// 正常运行。如果设置自定义处理,必须保证进程随后退出。
	OnFatal func(error)

	mu     sync.Mutex
	claims map[int32]*claimEntry
	hs     map[int32]*handle
	// paused 记录「哪个分区被哪个 handle 暂停了」。放在 Runner 层而不是
	// handle 上,是为了让 stop() 能可靠地恢复:handle 被摘掉之后,它的
	// paused 字段就没人看得见了,而 kgo 的 paused 集合会跨 rebalance 残留
	// (分区迁回后不再 fetch,静默停摆)。
	paused map[int32]*handle

	// closing 表示已经进入关停。rebalance 回调可能在 Close 执行期间被
	// franz-go 调用,而 Close 先取一次 handle 快照再逐个停 —— 快照之后
	// 新分配的分区如果不挡住,会留下一个没人 stop、没有最终快照的 worker,
	// 随后 client 关闭让它的 emit 失败并触发 fatal 假故障。
	closing atomic.Bool
}

// claimEntry 保证一个分区在一次归属期间只 Claim 一次(epoch 只 +1)。
type claimEntry struct {
	once  sync.Once
	claim seq.Claim
	err   error
}

// claimFor 是惰性、幂等的接管操作。OnPartitionsAssigned 与 AdjustFetchOffsetsFn
// 都调用它,无论谁先执行,得到的都是同一个 epoch 与同一个检查点。
// 失败的结果不缓存,下一次调用会重试。
func (r *Runner) claimFor(ctx context.Context, p int32) (seq.Claim, error) {
	r.mu.Lock()
	e := r.claims[p]
	if e == nil {
		e = &claimEntry{}
		r.claims[p] = e
	}
	r.mu.Unlock()

	e.once.Do(func() {
		e.claim, e.err = r.store.Claim(ctx, p)
		if e.err == nil {
			r.log.Info("claimed partition", "partition", p, "epoch", e.claim.Epoch, "raw_offset", e.claim.RawOffset)
		}
	})
	if e.err != nil {
		r.mu.Lock()
		if r.claims[p] == e {
			delete(r.claims, p)
		}
		r.mu.Unlock()
		return seq.Claim{}, fmt.Errorf("claim partition %d: %w", p, e.err)
	}
	return e.claim, nil
}

type handle struct {
	w      *seq.Worker
	cancel context.CancelFunc
	done   chan struct{}
}

func NewRunner(cfg Config, store seq.Store, rep seq.Replier, log *slog.Logger) (*Runner, error) {
	if cfg.SessionTimeout <= 0 {
		cfg.SessionTimeout = 10 * time.Second
	}
	if log == nil {
		log = slog.Default()
	}
	r := &Runner{
		cfg: cfg, log: log, store: store, rep: rep,
		claims: make(map[int32]*claimEntry),
		hs:     make(map[int32]*handle),
		paused: make(map[int32]*handle),
	}

	// 幂等 producer(franz-go 默认开启)+ acks=all,同分区内保序。
	// 按 raw 的分区号手动指定目标分区,不重新按 key 哈希。
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(cfg.ProducerLinger),
		kgo.ProducerBatchMaxBytes(1<<20),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RecordDeliveryTimeout(seq.DefaultDeliveryTimeout),
		// 内存上界:10 万条记录 × 单条最大 64KB = 6.4GB 理论值,不设字节
		// 上限等于把 OOM 留给 broker 抖动。512MB 之后 produce 阻塞,把突发
		// 积压压成背压(调用方是 sequencer worker,它的 drain 已有超时)。
		kgo.MaxBufferedRecords(100_000),
		kgo.MaxBufferedBytes(ProducerMaxBufferedBytes),
	)
	if err != nil {
		return nil, fmt.Errorf("new producer: %w", err)
	}
	// 告诉 Worker 这个交付上限:它决定 DedupWindow 的下界。未 ack 的去重条目
	// 必须活到回调到达,否则 markAcked 找不到条目,同一 cmid 会拿到第二个 seq。
	r.cfg.Worker.DeliveryTimeout = seq.DefaultDeliveryTimeout

	cons, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.RawTopic),
		kgo.InstanceID(cfg.InstanceID),
		kgo.SessionTimeout(cfg.SessionTimeout),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.DisableAutoCommit(), // 不使用组 offset,起点由 PG 检查点决定
		kgo.FetchMaxPartitionBytes(FetchMaxPartitionBytes),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()), // 越界时的兜底;worker 的 offset 连续性检查会报警
		kgo.AdjustFetchOffsetsFn(r.adjust),
		kgo.OnPartitionsAssigned(r.onAssigned),
		kgo.OnPartitionsRevoked(r.onRevoked),
		kgo.OnPartitionsLost(r.onLost),
	)
	if err != nil {
		prod.Close()
		return nil, fmt.Errorf("new consumer: %w", err)
	}
	r.prod, r.cons = prod, cons
	return r, nil
}

// errTopicUnavailable 表示 topic 还不存在或没有 leader。启动校验对它重试,
// 对其他错误(权限、网络)立即失败 —— 后者等多久都不会变好。
var errTopicUnavailable = errors.New("topic unavailable")

// verifyPartitions 校验「一个 conv 只落一个分区」这条运维前提。
//
// 完整的不变量是:同一个 conv 的所有 raw 记录,必须由同一个分区、同一个
// worker 按顺序处理。它由分区键(conv_id)+ partitioner + 分区数决定。
// 前两者写在代码里、构建时固定;分区数在 Kafka 里,只有启动时才能看到。
// 这条校验就是把「看不见的运维状态」变成「启动失败」。
func (r *Runner) verifyPartitions(ctx context.Context) error {
	cctx, cancel := context.WithTimeout(ctx, verifyTimeout)
	defer cancel()

	var lastErr error
	for {
		raw, err := r.topicPartitions(cctx, r.cfg.RawTopic)
		if err == nil {
			var seqParts int
			if seqParts, err = r.topicPartitions(cctx, r.cfg.SeqTopic); err == nil {
				if cerr := checkPartitionCounts(raw, seqParts, r.cfg.Partitions); cerr != nil {
					return cerr
				}
				r.log.Info("partition mapping verified",
					"raw", r.cfg.RawTopic, "raw_partitions", raw,
					"seq", r.cfg.SeqTopic, "seq_partitions", seqParts,
					"expected", r.cfg.Partitions)
				return nil
			}
		}
		lastErr = err
		if !errors.Is(err, errTopicUnavailable) {
			return fmt.Errorf("verify partitions: %w", err)
		}
		select {
		case <-cctx.Done():
			return fmt.Errorf("verify partitions: %q/%q 在 %s 内不可用(topic 未创建或没有 leader): %w",
				r.cfg.RawTopic, r.cfg.SeqTopic, verifyTimeout, lastErr)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// checkPartitionCounts 是纯函数:把「分区数不一致」的判定与 Kafka 调用分开,
// 这样它可以在没有 broker 的环境里被钉住。
func checkPartitionCounts(raw, seqParts, expected int) error {
	if raw <= 0 || seqParts <= 0 {
		return fmt.Errorf("partition metadata is empty: raw=%d seq=%d", raw, seqParts)
	}
	if raw != seqParts {
		return fmt.Errorf("raw 与 kafka-seq 的分区数不一致: raw=%d seq=%d。"+
			"两者必须相同,否则 ManualPartitioner 会把记录写进不存在的分区", raw, seqParts)
	}
	if expected > 0 && raw != expected {
		return fmt.Errorf("分区数与配置不一致: topic=%d expected=%d。"+
			"分区数决定 conv→分区的映射,变更会让同一个 conv 落到两个分区并产生重复 seq;"+
			"要改分区数必须停写并重建 topic(见 docs/seq.md)", raw, expected)
	}
	return nil
}

// topicPartitions 用 Metadata 请求读一个 topic 的分区数。
func (r *Runner) topicPartitions(ctx context.Context, topic string) (int, error) {
	req := &kmsg.MetadataRequest{
		Topics: []kmsg.MetadataRequestTopic{{Topic: kmsg.StringPtr(topic)}},
	}
	resp, err := r.cons.Request(ctx, req)
	if err != nil {
		return 0, fmt.Errorf("metadata %s: %w", topic, err)
	}
	md, ok := resp.(*kmsg.MetadataResponse)
	if !ok {
		return 0, fmt.Errorf("metadata %s: unexpected response type %T", topic, resp)
	}
	for _, t := range md.Topics {
		if t.Topic == nil || *t.Topic != topic {
			continue
		}
		if t.ErrorCode != 0 {
			e := kerr.ErrorForCode(t.ErrorCode)
			if errors.Is(e, kerr.UnknownTopicOrPartition) || errors.Is(e, kerr.LeaderNotAvailable) {
				return 0, fmt.Errorf("%w: %s: %v", errTopicUnavailable, topic, e)
			}
			return 0, fmt.Errorf("metadata %s: %w", topic, e)
		}
		if len(t.Partitions) == 0 {
			return 0, fmt.Errorf("%w: %s has no partitions", errTopicUnavailable, topic)
		}
		return len(t.Partitions), nil
	}
	return 0, fmt.Errorf("%w: %s missing from metadata response", errTopicUnavailable, topic)
}

// adjust 在 offset 拉取之后、开始消费之前调用(晚于 OnPartitionsAssigned):
// 把起点覆盖为 PG 检查点。Claim 复用 onAssigned 已经创建的结果,
// 若调用顺序与预期不同,这里会自己创建,两者拿到的是同一个 epoch。
func (r *Runner) adjust(ctx context.Context, in map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	out := make(map[string]map[int32]kgo.Offset, len(in))
	for topic, parts := range in {
		m := make(map[int32]kgo.Offset, len(parts))
		for p, off := range parts {
			if topic != r.cfg.RawTopic {
				m[p] = off
				continue
			}
			c, err := r.claimFor(ctx, p)
			if err != nil {
				return nil, err
			}
			m[p] = kgo.NewOffset().At(c.RawOffset)
		}
		out[topic] = m
	}
	return out, nil
}

func (r *Runner) onAssigned(ctx context.Context, _ *kgo.Client, assigned map[string][]int32) {
	// 关停中不再接管新分区:不 Claim(不推进 epoch),也不启动 worker。
	// 这些分区的 offset 没被本实例动过,下一个 owner 会从旧检查点重放。
	if r.closing.Load() {
		r.log.Warn("partitions assigned during shutdown, ignoring",
			"partitions", len(assigned[r.cfg.RawTopic]))
		return
	}
	for _, p := range assigned[r.cfg.RawTopic] {
		c, err := r.claimFor(ctx, p)
		if err != nil {
			r.fatal(err)
			return
		}
		wc := r.cfg.Worker
		wc.Partition = p
		w := seq.NewWorker(wc, c, r.store, &sink{cl: r.prod, topic: r.cfg.SeqTopic}, r.rep)

		// 用独立的 ctx,不继承 franz-go 的 session ctx:worker 的生命周期由
		// revoke/lost 回调通过 cancel 控制,而 session ctx 在 rebalance 时会先取消。
		wctx, wcancel := context.WithCancel(context.Background())
		h := &handle{w: w, cancel: wcancel, done: make(chan struct{})}
		r.mu.Lock()
		if r.closing.Load() {
			// Close 可能刚好在"检查 closing"与"登记 handle"之间开始。
			// 不登记,直接丢弃:没有 handle 的 worker 不会被 dispatch 到。
			r.mu.Unlock()
			wcancel()
			return
		}
		// SQ-05 防御:同一分区已有 handle 时,先停旧的再登记新的。
		//
		// 正常路径上 revoke/lost 必在再次 assign 之前完成(kgo 回调串行),
		// 这条不可达;但一旦 kgo 语义变化或回调出现竞态,旧 worker 会永远
		// 不被 stop —— 两个 worker 用同一 epoch 写快照,表现为 ErrFenced
		// 与 goroutine 泄漏。先摘出旧 handle,解锁后等它真正退出,再登记。
		if old := r.hs[p]; old != nil {
			r.mu.Unlock()
			old.cancel()
			<-old.done
			r.mu.Lock()
			if r.hs[p] == old {
				delete(r.hs, p)
			}
			delete(r.paused, p)
		}
		r.hs[p] = h
		// 新 worker 从 paused=false 开始;防御性清掉可能残留的暂停记录
		// (正常路径上 stop() 已经恢复过)。
		delete(r.paused, p)
		r.mu.Unlock()
		go func(p int32) {
			defer func() {
				// 先摘 handle 再关 done:摘掉之后 dispatch 从 r.hs 里根本拿不到它,
				// 已经拿到的调用方会因为 done 关闭而退出。不摘的话,已退出的 worker
				// 会继续被投递,批次被丢弃而本进程仍持有分区、永远不会重读。
				r.mu.Lock()
				if r.hs[p] == h {
					delete(r.hs, p)
				}
				r.mu.Unlock()
				close(h.done)
			}()
			if err := w.Run(wctx); err != nil {
				r.fatal(fmt.Errorf("partition %d worker: %w", p, err))
			}
		}(p)
	}
}

func (r *Runner) onRevoked(_ context.Context, _ *kgo.Client, revoked map[string][]int32) {
	r.stop(revoked[r.cfg.RawTopic], false)
}

func (r *Runner) onLost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	r.stop(lost[r.cfg.RawTopic], true)
}

// stop 阻塞到 worker 退出。revoke 回调返回前新 owner 拿不到该分区,
// 所以这里的最终快照不会与新 owner 的 Claim 交错。
func (r *Runner) stop(ps []int32, lost bool) {
	for _, p := range ps {
		r.mu.Lock()
		h := r.hs[p]
		delete(r.hs, p)
		delete(r.paused, p)
		r.mu.Unlock()
		if h != nil {
			if lost {
				h.w.SkipFinalSnapshot()
			}
			h.cancel()
			<-h.done
		}
		// 无条件恢复被暂停的分区:stop 之后 dispatch 不会再暂停它
		// (r.hs[p] 已删),而 kgo 的 paused 集合挂在 consumer 上、
		// assign/revoke 都不清除 —— 不恢复的话分区迁回后不再 fetch,
		// 无批次、无错误、无 fatal,只有 lag 上涨。
		r.cons.ResumeFetchPartitions(map[string][]int32{r.cfg.RawTopic: {p}})
		// 无论是否有 worker 都丢弃 claim:下一次归属必须重新 Claim(epoch++)。
		// 否则"adjust 已执行、但 onAssigned 之前就被撤销"这类情况会残留过期的 claim。
		r.mu.Lock()
		delete(r.claims, p)
		r.mu.Unlock()
	}
}

func (r *Runner) fatal(err error) {
	r.log.Error("fatal sequencer error, abandoning", "err", err)
	if r.OnFatal == nil {
		// 见 OnFatal 字段的注释:没有兜底处理时必须让进程死掉。
		panic(fmt.Sprintf("sequencer: partition abandoned with no OnFatal handler: %v", err))
	}
	r.OnFatal(err)
}

// Run 是 poll 循环,阻塞到 ctx 取消或 client 被 Close。两种情况都返回 nil:
// 退出原因不影响调用方 —— 分区归属由消费组决定,消费起点由 PG 检查点决定。
func (r *Runner) Run(ctx context.Context) error {
	// 开始消费前先校验分区映射的前提。这是整个 seq 方案唯一的「运维不变量」:
	// 违反它不会在运行时立刻报错,只会安静地产生重复 seq,所以必须在最前面挡。
	if err := r.verifyPartitions(ctx); err != nil {
		return err
	}

	// 用子 ctx 管 resumeLoop:Run 无论是 ctx 取消还是 client 关闭退出,
	// defer stop 都能让它停下来,不留孤儿 goroutine。
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	go r.resumeLoop(runCtx)
	for {
		fetches := r.cons.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, p int32, err error) {
			r.log.Error("fetch error", "topic", topic, "partition", p, "err", err)
		})
		fetches.EachPartition(func(ftp kgo.FetchTopicPartition) {
			if len(ftp.Records) == 0 {
				return
			}
			r.mu.Lock()
			h := r.hs[ftp.Partition]
			r.mu.Unlock()
			if h == nil {
				return // 已被撤销;新 owner 会从检查点重新读取
			}
			r.dispatch(h, ftp.Partition, convert(ftp.Records))
		})
	}
}

// dispatch 把批次放入该分区 worker 的有界队列。队列过高时暂停该分区的拉取。
// 所有批次都经过同一个 channel,所以无论 Pause 的语义如何,批间顺序都不会乱。
func (r *Runner) dispatch(h *handle, p int32, batch []seq.RawRecord) {
	// 先探一次 done:worker 可能刚退出但 handle 还没被摘掉。
	// 下面的 select 在两个 case 同时就绪时是随机选的,不先探一次就可能把
	// 一个永远不会被消费的批次写进 channel,并据此把分区暂停掉。
	select {
	case <-h.done:
		return
	default:
	}
	in := h.w.In()
	select {
	case in <- batch:
	case <-h.done:
		return
	}
	h.w.AddQueueBytes(seq.BatchBytes(batch))
	// 批数或字节任一超阈值都暂停拉取:少量大批次时批数还很浅,内存却已经
	// 上去了(SQ-03)。字节上限 0 表示只用批数限流。
	overBytes := h.w.Cfg().QueueMaxBytes > 0 && h.w.QueueBytes() > h.w.Cfg().QueueMaxBytes
	if len(in) > cap(in)*3/4 || overBytes {
		// pause 决策与 stop() 的摘除/恢复用同一把锁串行化:
		//   - stop 先摘:这里看到 r.hs[p] != h,不再暂停(否则 stop 恢复后
		//     又被这里暂停,分区永久停摆);
		//   - 这里先暂停:stop 会看到 r.paused[p] 并恢复。
		r.mu.Lock()
		if r.hs[p] == h && r.paused[p] == nil {
			r.paused[p] = h
			r.cons.PauseFetchPartitions(map[string][]int32{r.cfg.RawTopic: {p}})
		}
		r.mu.Unlock()
	}
}

// resumeLoop 在队列排空到 1/4 以下时恢复拉取。单独的 goroutine,
// 因为所有分区都被暂停时 PollFetches 会一直阻塞,poll 循环里没有机会恢复。
func (r *Runner) resumeLoop(ctx context.Context) {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		r.mu.Lock()
		for p, h := range r.hs {
			in := h.w.In()
			underBytes := h.w.Cfg().QueueMaxBytes <= 0 || h.w.QueueBytes() < h.w.Cfg().QueueMaxBytes/2
			if r.paused[p] == h && len(in) < cap(in)/4 && underBytes {
				delete(r.paused, p)
				r.cons.ResumeFetchPartitions(map[string][]int32{r.cfg.RawTopic: {p}})
			}
		}
		r.mu.Unlock()
	}
}

// Stats 聚合当前在线 worker 的计数。
//
// 视角是「当前归属的分区」:分区迁移后新 owner 从自己的检查点继续,
// 所以这是瞬时视图而不是进程生命周期累计 —— 指标名用 gauge 语义(snapshot
// 失败用 total 因为它是单调的、只增不减)。
func (r *Runner) Stats() seq.Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out seq.Stats
	for _, h := range r.hs {
		s := h.w.Stats()
		out.Processed += s.Processed
		out.Duplicates += s.Duplicates
		out.Invalid += s.Invalid
		out.Snapshots += s.Snapshots
		out.SnapshotFailures += s.SnapshotFailures
		out.EventDedupErrors += s.EventDedupErrors
		out.DedupEntries += s.DedupEntries
		out.Inflight += s.Inflight
	}
	return out
}

// Close 先停 worker(需要 producer 完成在途 ack),再关两个 client。
//
// ctx 是"等最终快照"的总预算,不是每个 worker 的预算:先并发取消全部
// worker,再统一等待。串行等会让总耗时随分区数线性相加(64 分区 × 每分区
// ≤10s 的最终快照),关停时间不可控。超时后仍然关 client —— 没做完最终快照
// 的 worker 下次从旧检查点重放,不丢数据。
//
// closing 标志在取 handle 快照之前置位,并循环直到 hs 为空:rebalance 回调
// 可能与 Close 并发(比如 assigned 恰好落在两次检查之间),循环保证这类
// 新登记的 handle 也会被停掉。
func (r *Runner) Close(ctx context.Context) {
	r.closing.Store(true)

	for {
		r.mu.Lock()
		if len(r.hs) == 0 {
			// 关停后不会再有合法 claim;残留的 claim 只可能是并发回调
			// 在 closing 置位前拿到的,直接清空,下一次归属重新 Claim。
			r.claims = make(map[int32]*claimEntry)
			r.mu.Unlock()
			break
		}
		hs := make(map[int32]*handle, len(r.hs))
		for p, h := range r.hs {
			hs[p] = h
		}
		r.hs = make(map[int32]*handle)
		r.paused = make(map[int32]*handle)
		r.mu.Unlock()

		// 先全部取消,再统一等:最终快照是并行的,总耗时 ≈ 最慢的那个,
		// 而不是每一个的和。
		for _, h := range hs {
			h.cancel()
		}
		for p, h := range hs {
			select {
			case <-h.done:
			case <-ctx.Done():
				r.log.Warn("sequencer worker did not stop in time, closing clients anyway",
					"partition", p)
			}
		}
	}

	r.cons.Close()
	r.prod.Close()
}

// ---------- 记录转换 ----------

// convert 不拷贝 Value:Body 直接指向 franz-go 的 fetch 响应缓冲区。
//
// 一个批次里的记录共享同一份响应 buffer(上限 FetchMaxPartitionBytes,4MB),
// 只要批次里还有一条记录被引用,整个 buffer 都不会被回收。QueueBatches 决定
// 最多积压多少批,调整时要按「批数 × 4MB」估算常驻内存。
func convert(recs []*kgo.Record) []seq.RawRecord {
	out := make([]seq.RawRecord, len(recs))
	for i, rec := range recs {
		o := &out[i]
		o.Offset = rec.Offset
		o.TsMillis = rec.Timestamp.UnixMilli() // raw topic 须配置 message.timestamp.type=LogAppendTime
		o.Conv = string(rec.Key)
		o.Body = rec.Value
		for _, h := range rec.Headers {
			switch h.Key {
			case seq.HdrSender:
				o.Sender = string(h.Value)
			case seq.HdrClientMsgID:
				o.ClientMsgID = string(h.Value)
			case seq.HdrReply:
				o.Reply = string(h.Value)
			case seq.HdrKind:
				o.Kind = string(h.Value)
			case seq.HdrDevice:
				o.Device = string(h.Value)
			case seq.HdrTraceParent:
				o.TraceParent = string(h.Value)
			}
		}
	}
	return out
}

// ---------- kafka-seq 的 producer 适配 ----------

type sink struct {
	cl    *kgo.Client
	topic string
}

func be8(v int64) []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, 8), uint64(v))
}

// Emit 的调用顺序即同分区内的写入顺序(单 client + 幂等 producer)。
func (s *sink) Emit(o seq.OutRecord, done func(error)) {
	rec := &kgo.Record{
		Topic:     s.topic,
		Partition: o.Partition, // 与 raw 同编号,配合 ManualPartitioner
		Key:       []byte(o.Conv),
		Value:     o.Body,
		Headers: []kgo.RecordHeader{
			{Key: seq.HdrSeq, Value: be8(o.Seq)},
			{Key: seq.HdrTs, Value: be8(o.TsMillis)},
			{Key: seq.HdrRawOffset, Value: be8(o.RawOffset)},
			{Key: seq.HdrSender, Value: []byte(o.Sender)},
			{Key: seq.HdrClientMsgID, Value: []byte(o.ClientMsgID)},
		},
	}
	// kind 原样带到 kafka-seq:下游(store)要靠它区分用户消息与会话事件。
	// 空值不写,与 raw 侧的约定一致。
	if o.Kind != "" {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: seq.HdrKind, Value: []byte(o.Kind)})
	}
	// device 同样原样透传:风控/多端策略的下游(分析、审核)从 kafka-seq
	// 也能拿到设备,不必回头查 raw。
	if o.Device != "" {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: seq.HdrDevice, Value: []byte(o.Device)})
	}
	// traceparent 原样透传到 kafka-seq:异步链路的下一跳(store/pusher)
	// 靠它把消费端 span 挂回生产端。
	if o.TraceParent != "" {
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: seq.HdrTraceParent, Value: []byte(o.TraceParent)})
	}
	s.cl.Produce(context.Background(), rec, func(_ *kgo.Record, err error) { done(err) })
}
