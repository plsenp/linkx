package pusher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/seqmsg"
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
	// OnPartitionsRevoked 在分区被回收时调用(rebalance 或关停)。
	// pusher 用它清空群成员缓存:缓存的一致性前提是「一个 conv 只被一个
	// 进程按序处理」,分区迁走后旧成员表可能已过期。
	OnPartitionsRevoked func()
	Logger              *slog.Logger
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
		// 分区被回收时清空成员缓存(CV-03):缓存按 conv 只在一个进程内
		// 成立,分区迁走再迁回后旧条目可能过期(最长 TTL),窗口内会推给
		// 已退群的人。
		kgo.OnPartitionsRevoked(func(context.Context, *kgo.Client, map[string][]int32) {
			if cfg.OnPartitionsRevoked != nil {
				cfg.OnPartitionsRevoked()
			}
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("pusher: new consumer: %w", err)
	}
	return &Consumer{cl: cl, fan: cfg.Fanout, log: cfg.Logger}, nil
}

// Run 阻塞到 ctx 取消。返回 nil 表示正常退出。
//
// 提交时机是「这一批处理完」。收件人解析失败(查库/查在线)会让整批不提交、
// **在内存里退避重试同一批**;超过 RetryBudget 才放弃并提交 —— 消息仍在
// conv_msg 里,客户端重连还能拉到,而卡死的分区会拖住后面所有人。
//
// 注意 franz-go 没有 max.poll.interval:组管理与心跳在独立 goroutine,
// 长时间不 poll 不会被踢出消费组。放弃预算是为了「别让一个坏批次拖住整个
// 分区」,不是为了「别被踢」。
//
// 重试不能靠「不提交 + 重新 poll」:franz-go 的消费位置在 poll 返回时就已推进,
// 旧批次在当前进程内不会再出现,而后续批次的提交会越过失败批的恢复点。
func (c *Consumer) Run(ctx context.Context) error {
	maxRecords := c.fan.cfg.MaxPollRecords
	if maxRecords <= 0 {
		// 零值兜底:NewFanout 会 setDefaults,但测试/内嵌装配可能直接构造。
		maxRecords = 500
	}
	for {
		// 限批:一个积压分区不限批时一次能拉回上万条,单批耗时会随积压
		// 线性放大(每条推送最坏等满 PushTimeout)。
		fetches := c.cl.PollRecords(ctx, maxRecords)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		for _, e := range fetches.Errors() {
			// 单个分区的拉取错误不影响其他分区已返回的记录,记日志继续。
			c.log.Warn("fetch error", "topic", e.Topic, "partition", e.Partition, "err", e.Err)
		}

		recs, msgs := c.decode(fetches)
		if len(msgs) > 0 {
			// 异步链路:从记录头恢复 trace ctx(OB-01)。
			if tp := msgs[0].TraceParent; tp != "" {
				ctx = obs.ExtractKafka(ctx, obs.KafkaHeaderCarrier{"traceparent": tp})
			}
		}
		if len(recs) == 0 {
			continue
		}
		if !c.deliverWithBudget(ctx, msgs) {
			// 进程关停:没处理完的批不提交,下次启动从检查点重读。
			return nil
		}
		c.commit(ctx, recs)
	}
}

// decode 把一批记录拆成两份:要提交的原始记录,和要推送的合法消息。
//
// 畸形记录只进原始记录:它必须被提交掉,否则分区永远卡在同一条上。
// 解析只在进入重试循环前做一次 —— 重试期间不会重复计 Invalid。
func (c *Consumer) decode(fetches kgo.Fetches) ([]*kgo.Record, []seqmsg.Message) {
	recs := make([]*kgo.Record, 0, fetches.NumRecords())
	msgs := make([]seqmsg.Message, 0, fetches.NumRecords())
	fetches.EachRecord(func(r *kgo.Record) {
		recs = append(recs, r)
		m, err := seqmsg.Parse(r)
		if err != nil {
			c.fan.c.Invalid.Add(1)
			c.log.Warn("skipping malformed record",
				"partition", r.Partition, "offset", r.Offset, "err", err)
			return
		}
		msgs = append(msgs, m)
	})
	return recs, msgs
}

// deliverWithBudget 退避重试同一批,直到成功、超过 RetryBudget 或 ctx 取消。
//
// 返回 false 只在进程关停时:此时整批不提交。超过预算返回 true(放弃并提交):
// 这批消息仍在 conv_msg 里,客户端重连能拉到,不提交只会让整个分区停在这里。
//
// Deliver 返回 error 意味着「谁该收」没算出来、一条都没推,所以重试整批不会
// 造成重复推送;网关推送失败不返回 error,不在重试范围内。
func (c *Consumer) deliverWithBudget(ctx context.Context, msgs []seqmsg.Message) bool {
	budget := c.fan.cfg.RetryBudget
	var elapsed, backoff time.Duration
	// done 是本批已成功推送的前缀长度。重试只作用于 msgs[done:] ——
	// 原实现整批重试会把前半批已成功的 conv 再推一遍(重试预算 2m 内约
	// 20 次),用户看到重复推送,而「Deliver 返回 error 意味着一 条都没推」
	// 只在单条路径成立。
	done := 0

	// push 预算是「整批推送阶段(含重试)」的总时限:单个网关黑洞时
	// pushAll 对每条消息同步等 PushTimeout,一批几百条就能让实例数分钟
	// 不 poll、不提交。超预算后放弃本批剩余推送并提交 —— 消息仍在
	// conv_msg,客户端重连按 seq 拉历史会补齐。
	pushBudget := c.fan.cfg.PushBudget
	if pushBudget <= 0 {
		pushBudget = 30 * time.Second // 零值兜底,见 MaxPollRecords 的说明
	}
	pushCtx, pushCancel := context.WithTimeout(ctx, pushBudget)
	defer pushCancel()

	for {
		n, err := c.processMessages(pushCtx, msgs[done:])
		done += n
		if err == nil {
			if pushCtx.Err() != nil {
				// 预算在推送过程中耗尽:本批可能部分/全部推送被放弃。
				// 计整批而不是「未处理数」:processMessages 对推送失败只计数
				// 不返回 error,pushAll 内部已经推了多少条这里看不到
				// (done 只反映「算收件人」的成功数)。
				c.fan.c.BudgetExhausted.Add(int64(len(msgs)))
				c.log.Warn("push budget exhausted mid-batch, committing with partial delivery",
					"msgs", len(msgs), "budget", c.fan.cfg.PushBudget)
			}
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if pushCtx.Err() != nil {
			// 路由阶段就耗尽了 push 预算:放弃并提交,不再按 RetryBudget 重试。
			c.fan.c.BudgetExhausted.Add(int64(len(msgs) - done))
			c.log.Error("push budget exhausted, giving up on a batch",
				"msgs", len(msgs), "delivered", done, "budget", c.fan.cfg.PushBudget, "err", err)
			return true
		}
		backoff = nextBackoff(backoff)
		if elapsed+backoff > budget {
			c.log.Error("giving up on a batch after retry budget",
				"msgs", len(msgs), "delivered", done, "budget", budget, "err", err)
			// 只计未完成的部分:已成功的子批不该算「放弃」。
			c.fan.c.Dead.Add(int64(len(msgs) - done))
			return true
		}
		elapsed += backoff
		c.log.Warn("deliver failed, retrying remaining sub-batch",
			"msgs", len(msgs), "delivered", done, "in", backoff, "elapsed", elapsed, "err", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return false
		}
	}
}

// processMessages 处理一批已解析的消息,返回第一个错误。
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
// 整批留给 deliverWithBudget 重试。
func (c *Consumer) processMessages(ctx context.Context, msgs []seqmsg.Message) (processed int, first error) {
	var (
		curConv  string
		curMsgs  []seqmsg.Message
		curStart int // curMsgs[0] 在 msgs 里的下标
	)
	flush := func() {
		if len(curMsgs) > 0 && first == nil {
			if err := c.fan.DeliverBatch(ctx, curMsgs); err != nil {
				first = fmt.Errorf("conv=%s seq=%d..%d (%d 条): %w",
					curConv, curMsgs[0].Seq, curMsgs[len(curMsgs)-1].Seq, len(curMsgs), err)
			} else {
				processed = curStart + len(curMsgs)
			}
		}
		// 复用底层数组:DeliverBatch 是同步的,返回时已经不再引用它。
		curMsgs = curMsgs[:0]
	}

	for i, m := range msgs {
		if first != nil {
			return processed, first
		}
		if m.Kind == deliver.KindConvEvent {
			flush()
			if first != nil {
				return processed, first
			}
			if err := c.fan.Deliver(ctx, m); err != nil {
				first = fmt.Errorf("conv=%s seq=%d: %w", m.Conv, m.Seq, err)
				return processed, first
			}
			processed = i + 1
			// 事件之后的消息要用新的成员集合,不能让它们接上前一批。
			curConv = ""
			continue
		}
		if m.Conv != curConv {
			flush()
			if first != nil {
				return processed, first
			}
			curConv = m.Conv
			curStart = i
		}
		curMsgs = append(curMsgs, m)
	}
	flush()
	return processed, first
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
