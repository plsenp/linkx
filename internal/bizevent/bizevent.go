// Package bizevent 是业务方消费 kafka-seq 的接入层。
//
// 业务语义(统计、计费、审计、搜索索引、机器人)不该以函数 hook 的形式挂在
// 投递路径上:
//
//   - 业务 panic 会打挂推送进程;
//   - 业务改逻辑没有历史可重算,只能从今往后对;
//   - 业务改一行要连带发布 linkx。
//
// 正确的形状是「另一个消费组」:kafka-seq 按 conv 分区,业务方起一个自己的
// group 就能拿到全量消息流,骨架零改动。本包把这件重复的事(解析、提交时机、
// 错误策略)收在一处,业务方只写一个 Handle。
//
// # 能看到什么
//
// 每条 seqmsg.Message 有 conv / seq / sender / kind / body / ts / raw_offset。
// body 是**原始字节**,能直接解成 linkx.msg.v1.Content 的业务方自己解(见
// msgv1),解不了的(比如 conv_event)按 kind 跳过。
//
// # 顺序
//
// 消息按 conv 分区,同一会话的全部记录(用户消息 + 会话事件)落在同一个分区。
// 本包不跨分区重排,所以业务方拿到的**同会话消息严格 seq 有序**。
//
// # 不重复、不丢失的边界
//
// 提交时机是「一批 Handle 返回 nil」。失败时按 Policy 处理,三种策略对应三种
// 业务语义,见 Policy 的注释。
//
// 无论哪种策略,**畸形记录一律跳过并计入 Invalid**:留着不提交会让分区永久
// 卡在那条记录上,而它永远不会变好。
package bizevent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/internal/seqmsg"
)

const (
	// GroupPrefix 是所有业务消费组的公共前缀。
	//
	// 它不是美观问题:消费组是 Kafka 的全局命名空间,业务方随手起一个
	// "pusher" 或 "store" 就会和骨架抢分区 —— 两边都只拿到一部分数据,
	// 而且谁都不报错,只是「消息好像少了」。前缀把这种事故压到接近零。
	GroupPrefix = "linkx-biz-"

	// DefaultTopic 是 kafka-seq 的 topic 名。
	DefaultTopic = "kafka-seq"
)

// GroupName 由业务名生成消费组名。
//
// 每个业务一个名字,不同业务之间不能共用:共用等于两个业务抢分区,
// 各自都只看到一部分消息。
func GroupName(service string) string {
	return GroupPrefix + strings.ToLower(strings.TrimSpace(service))
}

// Policy 是「一批处理失败之后怎么办」。
//
// 这不是技术选择,是业务语义:能不能丢、能不能等,只有业务方知道。
type Policy int

const (
	// PolicySkip 失败就跳过这批,交给 OnDead。
	//
	// 适合统计类:差一条不影响结论,而卡住分区会让所有指标停止更新。
	PolicySkip Policy = iota

	// PolicyRetry 无限重试,指数退避到 30s 封顶。
	//
	// 适合审计与计费:宁可落后,不可丢。代价是业务故障期间这个分区会停住 ——
	// 这是有意的,因为丢掉的记录没有任何地方能补回来。
	//
	// 注意:长时间停住会让 offset 落后,但不影响其他分区(各自的 offset 独立)。
	PolicyRetry

	// PolicyRetryThenSkip 重试 MaxRetries 次后跳过,交给 OnDead。
	//
	// 适合「尽力但不卡死」的场景,比如搜索索引:重建索引随时可以做,
	// 为了一条脏数据把整条流水线停掉不值得。
	PolicyRetryThenSkip
)

func (p Policy) String() string {
	switch p {
	case PolicySkip:
		return "skip"
	case PolicyRetry:
		return "retry"
	case PolicyRetryThenSkip:
		return "retry-then-skip"
	default:
		return "unknown"
	}
}

// Config 是消费者的依赖。
type Config struct {
	Brokers []string
	// Topic 默认 kafka-seq。
	Topic string
	// Service 是业务名,用于生成消费组(GroupName)。必填。
	Service string
	// FromStart 为 true 时从最早的消息开始消费。
	//
	// 新业务第一次上线通常要 false:它只关心从此刻之后发生的事,把三个月
	// 的历史重算一遍既慢又可能把旧数据写进新表。
	// 需要重算历史时改成 true,或者用 kafka 工具重置 offset。
	FromStart bool

	Policy Policy
	// MaxRetries 只对 PolicyRetryThenSkip 生效,默认 5。
	MaxRetries int

	// Handle 处理一批消息。返回 nil 表示这批已经处理完,可以提交。
	//
	// 一批里的消息来自多个会话(一次 poll 拿到的所有分区数据),但同一个
	// 会话的消息一定在批内保序。需要会话维度的状态时,业务方按 conv 分组。
	//
	// 调用是同步的:返回之前不要提交,所以 Handle 里不要做「发出去就不管」
	// 的事 —— 那样返回 nil 等于宣称处理完了。
	Handle func(ctx context.Context, batch []seqmsg.Message) error

	// OnDead 在放弃一批时调用,仅 PolicySkip / PolicyRetryThenSkip 生效。
	// 可以为 nil,那样只打日志。典型用途:写死信表,事后人工补。
	OnDead func(ctx context.Context, batch []seqmsg.Message, err error)

	Logger *slog.Logger
}

// Stats 是消费统计。
type Stats struct {
	Processed int64 // 解析成功并交给 Handle 的消息数(不含重试)
	Invalid   int64 // 畸形记录数,已跳过
	Dead      int64 // 被放弃的消息数
	Batches   int64 // Handle 调用次数
}

// Consumer 消费 kafka-seq 并交给 Handle。
type Consumer struct {
	cl  *kgo.Client
	cfg Config
	log *slog.Logger

	// commitFn 是测试缝:生产路径永远是 cl.CommitRecords。核心理由是
	// "失败批必须原地重试、只有成功才提交"这条性质值得一个会失败的测试守着,
	// 而它不需要真的 Kafka(见 TestConsumeBatchRetriesSameBatch)。
	commitFn func(ctx context.Context, recs []*kgo.Record)

	processed atomic.Int64
	invalid   atomic.Int64
	dead      atomic.Int64
	batches   atomic.Int64
}

func NewConsumer(cfg Config) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("bizevent: Brokers is required")
	}
	if strings.TrimSpace(cfg.Service) == "" {
		return nil, errors.New("bizevent: Service is required (它决定消费组名)")
	}
	if cfg.Handle == nil {
		return nil, errors.New("bizevent: Handle is required")
	}
	if cfg.Topic == "" {
		cfg.Topic = DefaultTopic
	}
	if cfg.Policy < PolicySkip || cfg.Policy > PolicyRetryThenSkip {
		// 未知策略在启动时报错,而不是跑起来之后按某个兜底分支静默运行 ——
		// 兜底成「无限重试」会让分区在业务故障时永久停住。
		return nil, fmt.Errorf("bizevent: unknown policy %d", cfg.Policy)
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 5
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	offset := kgo.NewOffset().AtEnd()
	if cfg.FromStart {
		offset = kgo.NewOffset().AtStart()
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumerGroup(GroupName(cfg.Service)),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumeResetOffset(offset),
		// 手动提交:业务方的「处理完」是一个明确的时间点,自动提交会在
		// 处理期间把 offset 推过去,那批消息就再也不会重来。
		kgo.DisableAutoCommit(),
		kgo.SessionTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("bizevent: new consumer: %w", err)
	}
	return &Consumer{cl: cl, cfg: cfg, log: cfg.Logger}, nil
}

// Stats 返回当前统计。并发安全。
func (c *Consumer) Stats() Stats {
	return Stats{
		Processed: c.processed.Load(),
		Invalid:   c.invalid.Load(),
		Dead:      c.dead.Load(),
		Batches:   c.batches.Load(),
	}
}

// Run 阻塞到 ctx 取消。返回 nil 表示正常退出。
func (c *Consumer) Run(ctx context.Context) error {
	for {
		fetches := c.cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		for _, e := range fetches.Errors() {
			// 单分区拉取错误不影响其他分区已返回的记录。
			c.log.Warn("fetch error", "topic", e.Topic, "partition", e.Partition, "err", e.Err)
		}

		recs := make([]*kgo.Record, 0, fetches.NumRecords())
		fetches.EachRecord(func(r *kgo.Record) { recs = append(recs, r) })
		if len(recs) == 0 {
			continue
		}
		if !c.consumeBatch(ctx, recs) {
			return nil // ctx 取消:这批没处理完,不提交,下次启动重读
		}
	}
}

// consumeBatch 在内存里重试**同一批**记录,直到成功、放弃或 ctx 取消。
//
// 为什么必须原地重试:franz-go 的消费位点在 PollFetches 返回时就已经推进,
// "不提交、下一轮重新 poll"并不会让这一批再出现;而后续成功批的
// CommitRecords 会隐含越过它的 offset —— 失败批因此永久丢失。这正是
// store/pusher 两个消费者都做的那件事(见 internal/store/consumer.go 的
// insertWithRetry 与本文件历史注释),bizevent 曾漏掉。
//
// 返回 false 只表示 ctx 取消(调用方不该提交);放弃策略命中返回 true,
// 此时这批已被明确标记为"不要了",要提交掉,否则分区会永久停在这里。
func (c *Consumer) consumeBatch(ctx context.Context, recs []*kgo.Record) bool {
	var (
		attempts int
		backoff  time.Duration
	)
	for {
		err := c.process(ctx, recs)
		if err == nil {
			c.commit(ctx, recs)
			return true
		}
		if c.giveUp(attempts) {
			c.log.Error("giving up on a batch",
				"records", len(recs), "attempts", attempts+1, "policy", c.cfg.Policy.String(), "err", err)
			c.dead.Add(int64(len(recs)))
			if c.cfg.OnDead != nil {
				c.cfg.OnDead(ctx, parseQuiet(recs), err)
			}
			c.commit(ctx, recs)
			return true
		}

		attempts++
		backoff = nextBackoff(backoff)
		c.log.Warn("handle failed, retrying same batch",
			"records", len(recs), "attempt", attempts, "in", backoff, "err", err)
		select {
		case <-time.After(backoff):
		case <-ctx.Done():
			return false
		}
	}
}

// giveUp 判断是否放弃这一批。
//
// attempts 是「已经重试过的次数」,不含首次。
func (c *Consumer) giveUp(attempts int) bool {
	switch c.cfg.Policy {
	case PolicySkip:
		// 首次失败就放弃。
		return true
	case PolicyRetry:
		return false
	case PolicyRetryThenSkip:
		return attempts >= c.cfg.MaxRetries
	default:
		// 构造时已经校验过,这里不可能到达。
		return false
	}
}

// process 解析并处理一批记录。
//
// 畸形记录被跳过(计入 Invalid),不进入 batch —— 它们不会因为重试而变好。
// 但它们的原始记录仍然要被提交,否则分区会卡死。
func (c *Consumer) process(ctx context.Context, recs []*kgo.Record) error {
	msgs := make([]seqmsg.Message, 0, len(recs))
	for _, r := range recs {
		m, err := seqmsg.Parse(r)
		if err != nil {
			c.invalid.Add(1)
			c.log.Warn("skipping malformed record",
				"partition", r.Partition, "offset", r.Offset, "err", err)
			continue
		}
		msgs = append(msgs, m)
	}
	if len(msgs) == 0 {
		// 整批都是畸形记录:没有可处理的内容,提交掉即可。
		return nil
	}

	c.batches.Add(1)
	if err := c.cfg.Handle(ctx, msgs); err != nil {
		return err
	}
	c.processed.Add(int64(len(msgs)))
	return nil
}

// parseQuiet 给 OnDead 用的尽力解析:畸形记录直接丢掉,不报错。
func parseQuiet(recs []*kgo.Record) []seqmsg.Message {
	out := make([]seqmsg.Message, 0, len(recs))
	for _, r := range recs {
		if m, err := seqmsg.Parse(r); err == nil {
			out = append(out, m)
		}
	}
	return out
}

func (c *Consumer) commit(ctx context.Context, recs []*kgo.Record) {
	if c.commitFn != nil { // 测试缝:单测没有 *kgo.Client
		c.commitFn(ctx, recs)
		return
	}
	if err := c.cl.CommitRecords(ctx, recs...); err != nil {
		// 提交失败会导致这批重来。业务方的 Handle 必须能承受重复处理
		// (至少是幂等的),这一点写进了文档。
		c.log.Warn("commit failed, batch will be redelivered", "records", len(recs), "err", err)
	}
}

// Close 关掉 Kafka 客户端。Run 返回之后再调。
func (c *Consumer) Close() { c.cl.Close() }

// nextBackoff 从 100ms 起翻倍,封顶 30s。
//
// 封顶比 pusher 的 5s 宽松:pusher 迟迟不能推会让用户看到「消息不来」,
// 而业务方落后几秒通常无人察觉 —— 用更大的间隔换更小的重试风暴。
func nextBackoff(prev time.Duration) time.Duration {
	if prev <= 0 {
		return 100 * time.Millisecond
	}
	if next := prev * 2; next < 30*time.Second {
		return next
	}
	return 30 * time.Second
}
