package pusher

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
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

// deliverWithBudget 在重试预算内重试「失败的组」,预算耗尽后放弃并提交整批。
//
// done 的语义从「连续前缀长度」改成「成功组的记录数」:组间并行后完成
// 顺序不再是批内顺序,按前缀切片重试会重复处理前缀之后的成功组(无害但
// 浪费预算)。重试只作用于失败的组,组内重新串行 —— 与原来的语义等价,
// 只是重试单位从「前缀切片」变成「失败组集合」。
func (c *Consumer) deliverWithBudget(ctx context.Context, msgs []seqmsg.Message) bool {
	budget := c.fan.cfg.RetryBudget
	var elapsed, backoff time.Duration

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

	groups := splitConvGroups(msgs)
	total := len(msgs)
	for {
		failed, err := c.processGroups(pushCtx, groups)
		done := total - recordsOf(failed)
		if err == nil {
			if pushCtx.Err() != nil {
				// 预算在推送过程中耗尽:本批可能部分/全部推送被放弃。
				// 计整批而不是「未处理数」:processGroup 对推送失败只计数
				// 不返回 error,实际推了多少条这里看不到。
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
		groups = failed
	}
}

// msgGroup 是同一会话的连续记录段。组内按 offset 顺序处理(顺序保证),
// 不同组之间没有依赖,可以并行。
type msgGroup struct {
	start int // 组首记录在批内的下标(诊断 / 失败重试用)
	msgs  []seqmsg.Message
}

// splitConvGroups 把一批记录按会话切成连续组。
//
// 同一 conv 的记录必须落在同一组:组内串行是「同会话顺序」的唯一保证。
// 事件消息不单独成组 —— 它和同 conv 的后续消息有先后关系(事件先失效
// 成员缓存,后续消息才能查到新成员),切开并行会破坏这个顺序。
func splitConvGroups(msgs []seqmsg.Message) []msgGroup {
	// 按 conv 全局归组,不能只切「连续段」:一次 poll 返回的是多个分区的
	// 合并结果,同 conv 的记录会和其他分区的记录交错出现。按连续段切会把
	// 同一会话拆成两组并行处理,直接破坏「同 conv 有序」这个前提。
	//
	// 组的 start 取组内首条记录在批内的下标(重试与诊断用);组内保持
	// 批内相对顺序(即 Kafka 分区内的 offset 顺序)。
	byConv := make(map[string]int, 8)
	var groups []msgGroup
	for i, m := range msgs {
		idx, ok := byConv[m.Conv]
		if !ok {
			idx = len(groups)
			byConv[m.Conv] = idx
			groups = append(groups, msgGroup{start: i})
		}
		groups[idx].msgs = append(groups[idx].msgs, m)
	}
	return groups
}

// processMessages 处理一批记录,组间并行、组内串行。
//
// 返回「成功处理的记录数」与第一个错误;失败组由 deliverWithBudget 重试。
// 并行只发生在批内处理阶段 —— offset 提交仍由 Run 在整批 barrier 之后
// 一次性完成,因为 Kafka 的 committed offset 是分区级位置,不能按 conv 跳:
// 跳过未完成的 conv 会在崩溃时丢推送。最坏情况是「已处理组重复推送」,
// 客户端按 (conv, seq) 去重吸收。
func (c *Consumer) processMessages(ctx context.Context, msgs []seqmsg.Message) (processed int, first error) {
	groups := splitConvGroups(msgs)
	failed, first := c.processGroups(ctx, groups)
	failedSet := make(map[int]bool, len(failed))
	for _, g := range failed {
		failedSet[g.start] = true
	}
	for _, g := range groups {
		if !failedSet[g.start] {
			processed += len(g.msgs)
		}
	}
	return processed, first
}

// processGroups 并行处理若干组(组内串行),返回失败的组与第一个错误。
//
// 失败组继续处理其余组:不同 conv 的失败原因可能独立(某个群成员查询
// 失败不该让其他群的消息卡住),全部失败组收集后由调用方统一重试。
func (c *Consumer) processGroups(ctx context.Context, groups []msgGroup) (failed []msgGroup, first error) {
	if len(groups) == 0 {
		return nil, nil
	}
	conc := c.fan.cfg.BatchConcurrency
	if conc <= 1 || len(groups) == 1 {
		// 单组/串行:不为一个组付 goroutine 开销。
		for _, g := range groups {
			if ctx.Err() != nil {
				failed = append(failed, g)
				continue
			}
			if err := c.processGroup(ctx, g); err != nil {
				failed = append(failed, g)
				if first == nil {
					first = err
				}
			}
		}
		return failed, first
	}

	// 并行路径:信号量限并发,错误按组下标收集(保证 first 是「组顺序上的
	// 第一个错误」,与串行语义一致,便于测试与日志诊断)。
	sem := make(chan struct{}, conc)
	errs := make([]error, len(groups))
	var wg sync.WaitGroup
	for i := range groups {
		g := groups[i]
		wg.Add(1)
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			// 预算耗尽:未启动的组标记为未完成(errs[i] 非 nil)。
			errs[i] = ctx.Err()
			wg.Done()
			continue
		}
		go func(idx int, g msgGroup) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := c.processGroup(ctx, g); err != nil {
				errs[idx] = err
			}
		}(i, g)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			failed = append(failed, groups[i])
			if first == nil {
				first = err
			}
		}
	}
	return failed, first
}

// processGroup 处理一个会话段:普通消息攒批走 DeliverBatch,事件单独走
// Deliver(事件会先失效成员缓存,必须排在它后面的消息之前)。
func (c *Consumer) processGroup(ctx context.Context, g msgGroup) error {
	var (
		cur  []seqmsg.Message
		head *seqmsg.Message // cur[0],错误信息用
	)
	flush := func() error {
		if len(cur) == 0 {
			return nil
		}
		if err := c.fan.DeliverBatch(ctx, cur); err != nil {
			return fmt.Errorf("conv=%s seq=%d..%d (%d 条): %w",
				head.Conv, head.Seq, cur[len(cur)-1].Seq, len(cur), err)
		}
		cur = cur[:0]
		head = nil
		return nil
	}
	for i := range g.msgs {
		m := g.msgs[i]
		if m.Kind == deliver.KindConvEvent {
			if err := flush(); err != nil {
				return err
			}
			if err := c.fan.Deliver(ctx, m); err != nil {
				return fmt.Errorf("conv=%s seq=%d: %w", m.Conv, m.Seq, err)
			}
			continue
		}
		if head == nil {
			head = &m
		}
		cur = append(cur, m)
	}
	return flush()
}

// recordsOf 返回若干组的记录总数。
func recordsOf(groups []msgGroup) int {
	n := 0
	for _, g := range groups {
		n += len(g.msgs)
	}
	return n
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
