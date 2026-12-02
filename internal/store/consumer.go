package store

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/seqmsg"
)

// ConsumerConfig 是消费者的依赖。
type ConsumerConfig struct {
	Brokers []string
	Topic   string
	// Group 必须与 sequencer 的消费组不同。共用一个组会让两个消费者
	// 互相抢分区:store 拿到一半、sequencer 拿到另一半,两边都缺数据。
	Group  string
	Logger *slog.Logger
	// Observer 观测落库阶段耗时;nil = 关闭。
	Observer StageObserver
}

// StageObserver 观测落库阶段耗时。接口放本包,不让埋点引入指标依赖。
type StageObserver interface {
	Observe(stage string, d time.Duration)
}

// Consumer 把 kafka-seq 的记录落进 conv_msg。
type Consumer struct {
	cl       *kgo.Client
	st       *Store
	observer StageObserver
	log      *slog.Logger

	stored     atomic.Int64
	duplicates atomic.Int64
	invalid    atomic.Int64
	dead       atomic.Int64 // 永久错误被跳过的记录数(死信)
}

func NewConsumer(cfg ConsumerConfig, st *Store) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("store: Brokers is required")
	}
	if cfg.Topic == "" {
		cfg.Topic = "kafka-seq"
	}
	if cfg.Group == "" {
		return nil, errors.New("store: Group is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// 新消费组从头读:历史消息不能因为「store 上线晚」而丢掉。
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// 手动提交。自动提交是在 poll 之后按定时器跑的,它不知道我们有没有
		// 写完 PG —— 写失败但 offset 已经提交,那条消息就永久丢了。
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("store: new consumer: %w", err)
	}
	return &Consumer{cl: cl, st: st, observer: cfg.Observer, log: cfg.Logger}, nil
}

// Stats 是消费计数。
//
// Duplicates 持续增长说明 offset 提交一直在失败(每次重启都重读同一段);
// Invalid 非零说明上游写了畸形记录,需要查 sequencer 或 ingress。
type Stats struct {
	Stored     int64
	Duplicates int64
	Invalid    int64
	// Dead 是永久错误(约束/数据异常)被跳过的记录数。
	// >0 表示有数据永久缺失,必须告警并人工补数据。
	Dead int64
}

func (c *Consumer) Stats() Stats {
	return Stats{
		Stored:     c.stored.Load(),
		Duplicates: c.duplicates.Load(),
		Invalid:    c.invalid.Load(),
		Dead:       c.dead.Load(),
	}
}

// Run 阻塞到 ctx 取消。
//
// 提交 offset 的时机是「写入成功之后」。写入失败时整批不提交,**在内存里
// 退避重试同一批**,直到成功或进程关停 —— 重复的部分靠主键 (conv_id, seq)
// 去重,代价只是多写一次。
//
// 不能靠「不提交 + 重新 poll」重试:franz-go 的消费位置在 poll 返回时就已
// 推进,不提交只影响重启后的恢复点,旧批次在当前进程内不会再出现。而下一批
// 写成功后的 CommitRecords 按 offset+1 提交,会把失败批的恢复点也一并越过
// —— 那才是真的永久丢失。
//
// 反过来做(先提交再写)同样会让失败的那批永久丢失,而 Kafka 的 offset 一旦
// 提交就回不去了。
//
// store 没有放弃预算:它消费的是数据,分区堵住是正确选择。PG 持续故障时
// 本实例停止 poll,但 franz-go 的组管理与心跳在独立 goroutine(没有
// max.poll.interval 这个配置),不会被踢出消费组;进程重启后从检查点重读
// 同一段,正确性不变。代价是停摆期间整个实例不推进,所以需要告警。
func (c *Consumer) Run(ctx context.Context) error {
	for {
		fetches := c.cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				// 单个分区的拉取错误不影响其他分区已返回的记录,记日志继续。
				c.log.Warn("fetch error", "topic", e.Topic, "partition", e.Partition, "err", e.Err)
			}
		}

		recs, msgs := c.decode(fetches)
		if len(msgs) > 0 {
			// 异步链路:从记录头恢复 trace ctx(OB-01),后续日志/span 能挂回
			// 生产端。取批次首条的 traceparent —— 一批记录通常来自同一条
			// 发送链路,逐条恢复只会多分配。
			if tp := msgs[0].TraceParent; tp != "" {
				ctx = obs.ExtractKafka(ctx, obs.KafkaHeaderCarrier{"traceparent": tp})
			}
			insertStart := time.Now()
			n, skipped, err := insertWithRetry(ctx, c.st.Insert, msgs, c.log)
			if c.observer != nil {
				c.observer.Observe("insert", time.Since(insertStart))
			}
			if err != nil {
				// 进程关停:没写完的批不提交,下次启动从检查点重读。
				return nil
			}
			c.stored.Add(int64(n))
			if skipped > 0 {
				c.dead.Add(int64(skipped))
			}
			if dup := int64(len(msgs) - n - skipped); dup > 0 {
				c.duplicates.Add(dup)
			}
		}
		if len(recs) == 0 {
			continue
		}
		if err := c.cl.CommitRecords(ctx, recs...); err != nil {
			// 提交失败不会丢数据:重启后重复消费,写入时命中去重。
			// 但它会让 Duplicates 涨上去,是「提交一直失败」的信号。
			c.log.Warn("commit failed, will re-consume on restart", "records", len(recs), "err", err)
		}
	}
}

// insertWithRetry 退避重试同一批,直到写入成功或 ctx 取消。
//
// insert 抽成参数是为了脱离 PG 单测这条循环:重试必须作用于内存里的同一批,
// 这条性质值得一个会失败的测试守着。
//
// Insert 是幂等的(主键 ON CONFLICT DO NOTHING),且部分分片可能已写入,
// 重试整批安全。只有 ctx 取消才返回 error;调用方此时不该提交 offset。
//
// 返回 (stored, skipped, err):skipped 是「重试不会好」的记录数,已跳过并
// 计入死信。不跳过的话,一条毒消息会让整批无限重试、整个实例停摆 ——
// 这是比「少一条」更严重的事故(其余分区的数据全都不落库)。
func insertWithRetry(ctx context.Context, insert func(context.Context, []Message) (int, error), msgs []Message, log *slog.Logger) (stored, skipped int, err error) {
	var backoff time.Duration
	for {
		n, err := insert(ctx, msgs)
		if err == nil {
			return n, 0, nil
		}
		if ctx.Err() != nil {
			return 0, 0, ctx.Err()
		}
		if isPermanentInsertError(err) {
			// 整批里有毒消息:逐条重试,把坏的挑出来跳过。
			return insertSkippingPoison(ctx, insert, msgs, log)
		}
		if backoff == 0 {
			backoff = 100 * time.Millisecond
		} else {
			backoff = min(backoff*2, 5*time.Second)
		}
		log.Error("insert failed, retrying same batch",
			"msgs", len(msgs), "in", backoff, "err", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return 0, 0, ctx.Err()
		}
	}
}

// insertSkippingPoison 逐条插入,把永久失败的记录挑出来跳过。
//
// 逐条是 N 次往返,但只在出现永久错误时走这条路:毒消息是异常路径,
// 而整批无限重试会让整个实例停摆(比慢严重得多)。
func insertSkippingPoison(ctx context.Context, insert func(context.Context, []Message) (int, error), msgs []Message, log *slog.Logger) (stored, skipped int, err error) {
	for _, m := range msgs {
		n, ierr := insert(ctx, []Message{m})
		if ierr == nil {
			stored += n
			continue
		}
		if ctx.Err() != nil {
			return stored, skipped, ctx.Err()
		}
		if !isPermanentInsertError(ierr) {
			// 期间出现暂时错误:已写入的部分是幂等的,交给外层整批重试。
			return stored, skipped, ierr
		}
		skipped++
		// 死信必须有 Error 级信号:一条记录被放弃 = 数据永久缺失。
		log.Error("skipping poison record (permanent insert error)",
			"conv", m.Conv, "seq", m.Seq, "err", ierr)
	}
	return stored, skipped, nil
}

// Close 关掉 Kafka 客户端。Run 返回之后再调。
func (c *Consumer) Close() { c.cl.Close() }

// decode 把一批记录拆成两份:要提交的原始记录,和要写库的消息。
//
// 畸形记录会进原始记录但不进消息列表 —— 它必须被提交掉。留着它不提交,
// 下次还会拉到同一条,分区就永远卡在这里。
func (c *Consumer) decode(fetches kgo.Fetches) ([]*kgo.Record, []Message) {
	recs := make([]*kgo.Record, 0, fetches.NumRecords())
	msgs := make([]Message, 0, fetches.NumRecords())

	fetches.EachRecord(func(r *kgo.Record) {
		recs = append(recs, r)
		m, err := seqmsg.Parse(r)
		if err != nil {
			c.invalid.Add(1)
			c.log.Warn("skipping malformed record",
				"partition", r.Partition, "offset", r.Offset, "err", err)
			return
		}
		msgs = append(msgs, m)
	})
	return recs, msgs
}
