package pusher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/deliver"
	"github.com/plsenp/linkx/seqmsg"
)

// ConsumerConfig 是消费者的依赖。
type ConsumerConfig struct {
	Brokers []string
	// Topic 默认 kafka-seq。
	Topic string
	// Group 必须与 sequencer、store 的消费组都不同:共用一个组会让它们
	// 互相抢分区,每个都只拿到一部分,全都缺数据。
	Group  string
	Fanout *Fanout
	Logger *slog.Logger
}

// Consumer 消费 kafka-seq 并交给 Fanout 推送。
type Consumer struct {
	cl  *kgo.Client
	fan *Fanout
	log *slog.Logger
}

func NewConsumer(cfg ConsumerConfig) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("pusher: Brokers is required")
	}
	if cfg.Topic == "" {
		cfg.Topic = "kafka-seq"
	}
	if cfg.Group == "" {
		return nil, errors.New("pusher: Group is required")
	}
	if cfg.Fanout == nil {
		return nil, errors.New("pusher: Fanout is required")
	}
	if cfg.Logger == nil {
		cfg.Logger = cfg.Fanout.log
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic),
		// 从末尾开始。这与 store 的 AtStart 相反,因为两者消费的东西不同:
		// store 消费的是「数据」,历史必须补齐;pusher 消费的是「动作」,
		// 把历史重推一遍等于给每个在线用户发一堆重复帧 —— 客户端本来就会
		// 在连接时按 seq 拉一遍历史。
		kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
		// 手动提交:推送结果只有「发过」和「没发」,不存在「写了一半」。
		// 自动提交会在重试窗口里把 offset 推过去,那批消息就再也不会被推。
		kgo.DisableAutoCommit(),
		// 默认 5m。RetryBudget 必须小于它,否则退避期间会被踢出消费组。
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("pusher: new consumer: %w", err)
	}
	return &Consumer{cl: cl, fan: cfg.Fanout, log: cfg.Logger}, nil
}

// Run 阻塞到 ctx 取消。返回 nil 表示正常退出。
//
// 提交时机是「这一批处理完」。收件人解析失败(查库/查在线)会让整批不提交、
// 退避重试;超过 RetryBudget 才放弃并提交,避免把分区卡死到超过
// max.poll.interval 被踢出消费组 —— 那时候消息仍在 conv_msg 里,客户端
// 重连还能拉到,而卡死的分区会拖住后面所有人。
func (c *Consumer) Run(ctx context.Context) error {
	var (
		elapsed time.Duration // 这批已经花掉的退避时间
		backoff time.Duration
		budget  = c.fan.cfg.RetryBudget
	)

	for {
		fetches := c.cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		for _, e := range fetches.Errors() {
			// 单个分区的拉取错误不影响其他分区已返回的记录,记日志继续。
			c.log.Warn("fetch error", "topic", e.Topic, "partition", e.Partition, "err", e.Err)
		}

		recs, err := c.process(ctx, fetches)
		if err == nil {
			if len(recs) > 0 {
				c.commit(ctx, recs)
			}
			elapsed, backoff = 0, 0
			continue
		}

		// 失败:不提交,退避后重拉同一段。
		backoff = nextBackoff(backoff)
		if elapsed+backoff > budget {
			c.log.Error("giving up on a batch after retry budget",
				"records", len(recs), "budget", budget, "err", err)
			c.fan.c.Dead.Add(int64(len(recs)))
			// 提交掉这批。它们已经是 conv_msg 的一部分(store 独立消费),
			// 客户端重连能拉到;不提交只会让整个分区停在这里。
			if len(recs) > 0 {
				c.commit(ctx, recs)
			}
			elapsed, backoff = 0, 0
			continue
		}
		elapsed += backoff
		c.log.Warn("deliver failed, retrying",
			"records", len(recs), "in", backoff, "elapsed", elapsed, "err", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return nil
		}
	}
}

// process 处理一批记录,返回这批的全部原始记录(用于提交)和第一个错误。
//
// 攒批:一次 poll 里同一个会话的连续用户消息合成一批,共享一次收件人与
// 在线查询。实测(一万人群)稳态下一次 poll 平均拿到 2 条同会话记录,积压时
// p90 四百多条 —— 所以不需要引入时间窗口去「等」,poll 的天然批次就够了。
//
// 会话事件不能进批:它会让成员缓存失效,事件前后的消息收件人可能不同。
// 遇到事件时先把已攒的冲掉,再单独处理它。
//
// 出错后不再处理后续记录:Deliver 的错误只来自查库或查在线的系统级故障,
// 后面那些记录会遇到同一个故障,逐个试只是把故障期间的时间耗在重试上。
//
// 返回的记录始终是完整的这一批 —— 放弃重试时要靠它把 offset 推过去,
// 只返回「处理过的」会让失败的记录永远停在那里。
func (c *Consumer) process(ctx context.Context, fetches kgo.Fetches) ([]*kgo.Record, error) {
	recs := make([]*kgo.Record, 0, fetches.NumRecords())
	var first error

	var (
		curConv string
		curMsgs []seqmsg.Message
	)
	flush := func() {
		if len(curMsgs) > 0 && first == nil {
			if err := c.fan.DeliverBatch(ctx, curMsgs); err != nil {
				first = fmt.Errorf("conv=%s seq=%d..%d (%d 条): %w",
					curConv, curMsgs[0].Seq, curMsgs[len(curMsgs)-1].Seq, len(curMsgs), err)
			}
		}
		// 复用底层数组:DeliverBatch 是同步的,返回时已经不再引用它。
		curMsgs = curMsgs[:0]
	}

	fetches.EachRecord(func(r *kgo.Record) {
		recs = append(recs, r)
		if first != nil {
			return
		}
		m, err := seqmsg.Parse(r)
		if err != nil {
			// 畸形记录必须提交掉。留着不提交的话,每次重拉都会看到同一条,
			// 分区就永远卡在这里。
			c.fan.c.Invalid.Add(1)
			c.log.Warn("skipping malformed record",
				"partition", r.Partition, "offset", r.Offset, "err", err)
			return
		}
		if m.Kind == deliver.KindConvEvent {
			flush()
			if err := c.fan.Deliver(ctx, m); err != nil {
				first = fmt.Errorf("conv=%s seq=%d: %w", m.Conv, m.Seq, err)
			}
			// 事件之后的消息要用新的成员集合,不能让它们接上前一批。
			curConv = ""
			return
		}
		if m.Conv != curConv {
			flush()
			curConv = m.Conv
		}
		curMsgs = append(curMsgs, m)
	})
	flush()
	return recs, first
}

func (c *Consumer) commit(ctx context.Context, recs []*kgo.Record) {
	if err := c.cl.CommitRecords(ctx, recs...); err != nil {
		// 提交失败不丢推送:下一轮重推同一段,客户端按 (conv, seq) 去重。
		c.log.Warn("commit failed, will re-push", "records", len(recs), "err", err)
	}
}

// Close 关掉 Kafka 客户端。Run 返回之后再调。
func (c *Consumer) Close() { c.cl.Close() }

// nextBackoff 是重试退避:100ms 起,每次翻倍,封顶 5s。
//
// 上限压得比较低是因为它决定「一次 Redis 抖动要多久才能恢复推送」:
// 5s 意味着一次抖动最多积压几秒的消息,而不是几十秒。
func nextBackoff(prev time.Duration) time.Duration {
	if prev <= 0 {
		return 100 * time.Millisecond
	}
	if next := prev * 2; next < 5*time.Second {
		return next
	}
	return 5 * time.Second
}
