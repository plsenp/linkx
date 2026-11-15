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
	"fmt"
	"log/slog"
	"sync"
	"time"

	seq "github.com/plsenp/linkx/sequencer"
	"github.com/twmb/franz-go/pkg/kgo"
)

type Config struct {
	Brokers        []string
	Group          string
	InstanceID     string // 静态成员 id,例如 pod 名;重启后保持分区归属,避免触发 rebalance
	RawTopic       string
	SeqTopic       string // 分区数必须与 RawTopic 相同(固定 64)
	SessionTimeout time.Duration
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

	mu     sync.Mutex
	paused bool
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
	}

	// 幂等 producer(franz-go 默认开启)+ acks=all,同分区内保序。
	// 按 raw 的分区号手动指定目标分区,不重新按 key 哈希。
	prod, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerLinger(2*time.Millisecond),
		kgo.ProducerBatchMaxBytes(1<<20),
		kgo.ProducerBatchCompression(kgo.Lz4Compression()),
		kgo.RecordDeliveryTimeout(seq.DefaultDeliveryTimeout),
		kgo.MaxBufferedRecords(100_000),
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
		kgo.FetchMaxPartitionBytes(4<<20),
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
		r.hs[p] = h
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
		r.mu.Unlock()
		if h != nil {
			if lost {
				h.w.SkipFinalSnapshot()
			}
			h.cancel()
			<-h.done
		}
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
	if len(in) > cap(in)*3/4 {
		h.mu.Lock()
		if !h.paused {
			h.paused = true
			r.cons.PauseFetchPartitions(map[string][]int32{r.cfg.RawTopic: {p}})
		}
		h.mu.Unlock()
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
		snapshot := make(map[int32]*handle, len(r.hs))
		for p, h := range r.hs {
			snapshot[p] = h
		}
		r.mu.Unlock()
		for p, h := range snapshot {
			in := h.w.In()
			h.mu.Lock()
			if h.paused && len(in) < cap(in)/4 {
				h.paused = false
				r.cons.ResumeFetchPartitions(map[string][]int32{r.cfg.RawTopic: {p}})
			}
			h.mu.Unlock()
		}
	}
}

// Close 先停 worker(需要 producer 完成在途 ack),再关两个 client。
func (r *Runner) Close() {
	r.mu.Lock()
	ps := make([]int32, 0, len(r.hs))
	for p := range r.hs {
		ps = append(ps, p)
	}
	r.mu.Unlock()
	r.stop(ps, false)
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
	s.cl.Produce(context.Background(), rec, func(_ *kgo.Record, err error) { done(err) })
}
