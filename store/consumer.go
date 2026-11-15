package store

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	seq "github.com/plsenp/linkx/sequencer"
)

// ConsumerConfig 是消费者的依赖。
type ConsumerConfig struct {
	Brokers []string
	Topic   string
	// Group 必须与 sequencer 的消费组不同。共用一个组会让两个消费者
	// 互相抢分区:store 拿到一半、sequencer 拿到另一半,两边都缺数据。
	Group  string
	Logger *slog.Logger
}

// Consumer 把 kafka-seq 的记录落进 conv_msg。
type Consumer struct {
	cl  *kgo.Client
	st  *Store
	log *slog.Logger

	stored     atomic.Int64
	duplicates atomic.Int64
	invalid    atomic.Int64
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
	return &Consumer{cl: cl, st: st, log: cfg.Logger}, nil
}

// Stats 是消费计数。
//
// Duplicates 持续增长说明 offset 提交一直在失败(每次重启都重读同一段);
// Invalid 非零说明上游写了畸形记录,需要查 sequencer 或 ingress。
type Stats struct {
	Stored     int64
	Duplicates int64
	Invalid    int64
}

func (c *Consumer) Stats() Stats {
	return Stats{
		Stored:     c.stored.Load(),
		Duplicates: c.duplicates.Load(),
		Invalid:    c.invalid.Load(),
	}
}

// Run 阻塞到 ctx 取消。
//
// 提交 offset 的时机是「写入成功之后」。写入失败时整批不提交,下一轮
// 重新拉同一段 —— 重复的部分靠主键 (conv_id, seq) 去重,代价只是多写一次。
//
// 反过来做(先提交再写)会让失败的那批永久丢失,而 Kafka 的 offset 一旦
// 提交就回不去了。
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
			n, err := c.st.Insert(ctx, msgs)
			if err != nil {
				// 不提交。下一轮重新拉到这条,重复部分靠主键吃掉。
				c.log.Error("insert failed, will re-consume",
					"msgs", len(msgs), "dup_hint", c.duplicates.Load(), "err", err)
				continue
			}
			c.stored.Add(int64(n))
			if dup := int64(len(msgs) - n); dup > 0 {
				c.duplicates.Add(dup)
			}
		}
		if len(recs) == 0 {
			continue
		}
		if err := c.cl.CommitRecords(ctx, recs...); err != nil {
			// 提交失败不会丢数据:下一轮重复消费,写入时命中去重。
			// 但它会让 Duplicates 涨上去,是「提交一直失败」的信号。
			c.log.Warn("commit failed, will re-consume", "records", len(recs), "err", err)
		}
	}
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
		m, err := decodeRecord(r)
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

// decodeRecord 从 header 里取出 seq / sender / kind / raw_offset。
//
// 缺 seq 或 seq <= 0 的记录无法落库:主键的一部分没有值,写进去也没有意义。
// sender 允许为 0(系统消息),但 header 必须存在 —— 缺失说明 upstream 漏写了。
func decodeRecord(r *kgo.Record) (Message, error) {
	m := Message{
		Conv: string(r.Key),
		Body: r.Value,
		Ts:   r.Timestamp.UnixMilli(),
	}
	if m.Conv == "" {
		return Message{}, errors.New("empty key (conv_id)")
	}

	var haveSeq, haveSender bool
	for _, h := range r.Headers {
		switch h.Key {
		case seq.HdrSeq:
			if len(h.Value) != 8 {
				return Message{}, fmt.Errorf("seq header is %d bytes, want 8", len(h.Value))
			}
			m.Seq = int64(binary.BigEndian.Uint64(h.Value))
			haveSeq = true
		case seq.HdrSender:
			uid, err := strconv.ParseInt(string(h.Value), 10, 64)
			if err != nil {
				return Message{}, fmt.Errorf("sender header %q: %w", h.Value, err)
			}
			m.Sender = uid
			haveSender = true
		case seq.HdrKind:
			m.Kind = string(h.Value)
		case seq.HdrRawOffset:
			if len(h.Value) == 8 {
				m.RawOffset = int64(binary.BigEndian.Uint64(h.Value))
			}
		}
	}
	if !haveSeq || m.Seq <= 0 {
		return Message{}, errors.New("missing or non-positive seq header")
	}
	if !haveSender {
		return Message{}, errors.New("missing sender header")
	}
	return m, nil
}
