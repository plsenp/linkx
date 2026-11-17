// Package pusher 把 kafka-seq 里的消息推给在线用户。
//
// 它是下行链路的「决策端」:决定一条消息该发给谁、那些人各自连在哪个网关,
// 然后把「一条消息 × 一批 uid」交给网关的 GatewayPushService 做本地扇出。
//
// # 推送是尽力而为
//
// 这条通路不承诺可靠投递。消息在 seq 分配之后就已经落进 conv_msg(store 是
// 独立的消费者),客户端重连时按 seq 拉历史,丢掉的推送在那里补齐。所以:
//
//   - 单条推送失败不阻塞消费,只计数 —— 卡住分区会让整批消息滞留,
//     代价比丢几条推送大得多;
//   - 成员查询/在线查询失败(系统级故障)会重试,但有时间预算:超过预算就
//     放弃这一批并提交 offset。理由同上,而且要避免超过 kafka 的
//     max.poll.interval 被踢出消费组。
//
// # 顺序
//
// 分区键是 conv_id,同一会话的 seq 落在同一分区;本包对每个分区串行处理,
// 所以同一会话天然有序。扇出时对不同网关并发,但它们推的是同一个 seq,
// 顺序在其中没有意义。
package pusher

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/conv"
	"github.com/plsenp/linkx/deliver"
	"github.com/plsenp/linkx/seqmsg"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// Config 是 Fanout 与 Consumer 共用的参数。
type Config struct {
	// LookupBatch 是 presence 批量查询一片多少个 uid,默认 500。
	// 太小会让往返次数上去,太大会让单次 pipeline 的响应体过大。
	LookupBatch int
	// PushTimeout 是单次 Push RPC 的超时,默认 3s。
	// 它只覆盖「网关把帧塞进各连接的队列」,不等待客户端收到。
	PushTimeout time.Duration
	// RouteTimeout 是「查成员 + 查在线」的时间预算,默认 5s。
	// 与 PushTimeout 分开:这两个阶段失败的性质不同。
	RouteTimeout time.Duration
	// RetryBudget 是一批记录放弃前允许重试多久,默认 2m。
	// 必须小于 kafka 的 max.poll.interval.ms(默认 5m),否则会被踢出消费组。
	RetryBudget time.Duration
	Logger      *slog.Logger
}

func (c *Config) setDefaults() {
	if c.LookupBatch <= 0 {
		c.LookupBatch = 500
	}
	if c.PushTimeout <= 0 {
		c.PushTimeout = 3 * time.Second
	}
	if c.RouteTimeout <= 0 {
		c.RouteTimeout = 5 * time.Second
	}
	if c.RetryBudget <= 0 {
		c.RetryBudget = 2 * time.Minute
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// GroupMembers 返回一个群会话当前在群的 uid。
//
// 只用于群会话:单聊不落 conv 表,由 Fanout 从 conv_id 直接解析。
type GroupMembers interface {
	ActiveMembers(ctx context.Context, conv string) ([]int64, error)
}

// Presence 批量查「这些用户各自连在哪些网关」。
//
// 返回的 map 只包含在线的人:不在 map 里 = 没有任何网关上的连接。
type Presence interface {
	Lookups(ctx context.Context, uids []int64) (map[int64][]string, error)
}

// Result 是一次 Push RPC 的回报,字段含义与 GatewayPushService.PushResponse 一致。
type Result struct {
	// Delivered 是成功入队的连接数(一个 uid 多端会计多次)。
	Delivered int32
	// Failed 是入队失败的连接数。
	Failed int32
	// Offline 是本网关找不到连接的 uid 数。
	Offline int32
}

// Client 把一条消息推给指定网关上的指定用户。
type Client interface {
	Push(ctx context.Context, gateway string, m seqmsg.Message, uids []int64) (Result, error)
}

// Counters 是累计计数,供监控采集。
//
// 除 Messages / Invalid 外全部是「量」而不是「次数」:Delivered 统计的是
// 连接数,一个 uid 三端在线就是三次。
type Counters struct {
	Messages   atomic.Int64 // 处理过的消息数(不含畸形记录)
	Invalid    atomic.Int64 // 畸形的 kafka 记录,已跳过
	Recipients atomic.Int64 // 累计收件人 uid 数
	NoRoute    atomic.Int64 // 收件人全部离线的消息数

	Delivered atomic.Int64 // 成功入队的连接数(网关回报)
	Failed    atomic.Int64 // 入队失败的连接数(网关回报)
	Offline   atomic.Int64 // 网关找不到连接的 uid 数(presence 脏数据信号）

	PushErrors  atomic.Int64 // Push RPC 失败次数
	RouteErrors atomic.Int64 // 成员查询 / 在线查询失败次数
	Dead        atomic.Int64 // 超过重试预算被放弃的消息数
}

// Stats 是 Counters 的快照。
type Stats struct {
	Messages    int64
	Invalid     int64
	Recipients  int64
	NoRoute     int64
	Delivered   int64
	Failed      int64
	Offline     int64
	PushErrors  int64
	RouteErrors int64
	Dead        int64
}

// Fanout 是单条消息的扇出:解析收件人 → 查在线 → 按网关分组 → 并行推。
//
// 它不认识 Kafka,可以脱离消费者单测。
type Fanout struct {
	members  GroupMembers
	presence Presence
	client   Client
	cfg      Config
	log      *slog.Logger
	c        Counters
}

func NewFanout(members GroupMembers, presence Presence, client Client, cfg Config) (*Fanout, error) {
	if members == nil {
		return nil, errors.New("pusher: GroupMembers is required")
	}
	if presence == nil {
		return nil, errors.New("pusher: Presence is required")
	}
	if client == nil {
		return nil, errors.New("pusher: Client is required")
	}
	cfg.setDefaults()
	return &Fanout{
		members:  members,
		presence: presence,
		client:   client,
		cfg:      cfg,
		log:      cfg.Logger,
	}, nil
}

// Stats 返回计数快照。
func (f *Fanout) Stats() Stats {
	return Stats{
		Messages:    f.c.Messages.Load(),
		Invalid:     f.c.Invalid.Load(),
		Recipients:  f.c.Recipients.Load(),
		NoRoute:     f.c.NoRoute.Load(),
		Delivered:   f.c.Delivered.Load(),
		Failed:      f.c.Failed.Load(),
		Offline:     f.c.Offline.Load(),
		PushErrors:  f.c.PushErrors.Load(),
		RouteErrors: f.c.RouteErrors.Load(),
		Dead:        f.c.Dead.Load(),
	}
}

// Deliver 推一条消息。返回 error 表示「谁该收这条消息」这一步没算出来,
// 调用方可以重试;推送本身的失败只计数,不返回。
//
// 区分这两类是因为它们的后果不同:收件人算不出来时这条消息一条都没推,
// 重试有意义;而某个网关推失败时,其他网关已经收到了,重试整条只会造成
// 重复推送 —— 客户端按 seq 去重,但那是不必要的流量。
func (f *Fanout) Deliver(ctx context.Context, m seqmsg.Message) error {
	// 会话事件一到,先让成员缓存失效,再算收件人。
	//
	// 这一步能成立,靠的是「一个 conv 只落一个分区、只被一个 pusher 实例
	// 按 seq 顺序处理」这个事实:看到事件的那一刻,就是「此后的消息必须
	// 重新查库」的分界线。没有这个前提,这里就得换成跨实例广播。
	f.invalidateMembers(m)

	// 查成员与查在线共用一份预算:它们属于同一个阶段(算出「推给谁」),
	// 失败的性质也相同 —— 都是系统级故障,可重试。
	rctx, rcancel := context.WithTimeout(ctx, f.cfg.RouteTimeout)
	defer rcancel()

	uids, err := f.recipients(rctx, m)
	if err != nil {
		f.c.RouteErrors.Add(1)
		return err
	}
	if len(uids) == 0 {
		// 空群:唯一成员刚退群,或有人的事件比这更早。不是错误。
		return nil
	}
	f.c.Recipients.Add(int64(len(uids)))

	routes, err := f.routes(rctx, uids)
	if err != nil {
		f.c.RouteErrors.Add(1)
		return err
	}
	f.c.Messages.Add(1)
	if len(routes) == 0 {
		// 全员离线。这是常态(大部分用户大部分时间不在线),不是错误。
		f.c.NoRoute.Add(1)
		return nil
	}

	// 推送用原 ctx:每个网关各自有 PushTimeout,不该被路由阶段的预算卡住。
	f.pushAll(ctx, m, routes)
	return nil
}

// recipients 解析一条消息的收件人。
//
// 单聊不查库:conv_id 就是 p:<uid>:<uid>,双方都在里面。伪造别人的单聊
// conv_id 只会让发送者自己被校验拒掉,所以这里不需要额外确认。
//
// 会话事件要额外加上当事人(见 eventTargets):按「当前成员」算的话,
// 刚被移出群的人收不到「你已被移出群聊」,客户端会一直显示那个群。
func (f *Fanout) recipients(ctx context.Context, m seqmsg.Message) ([]int64, error) {
	var base []int64
	if a, b, ok := conv.ParsePair(m.Conv); ok {
		base = []int64{a, b}
	} else {
		got, err := f.members.ActiveMembers(ctx, m.Conv)
		if err != nil {
			return nil, err
		}
		base = got
	}
	extra := eventTargets(m)
	if len(extra) == 0 {
		// 常见路径(用户消息)零分配:base 可能是缓存的内部切片,
		// 绝不能 append 到它上面。
		return base, nil
	}
	out := make([]int64, 0, len(base)+len(extra))
	out = append(out, base...)
	for _, uid := range extra {
		if !slices.Contains(out, uid) {
			out = append(out, uid)
		}
	}
	return out, nil
}

// invalidateMembers 在会话事件到达时丢掉成员缓存。
//
// 所有 conv_event 都失效,不只成员变更:事件类型是会长出来的(禁言、改名、
// 转让群主……),漏掉一类的代价是「那类变更之后的消息推错人」,而多失效
// 一次的代价只是一次查库。这两个代价不对称,所以选粗的那一侧。
func (f *Fanout) invalidateMembers(m seqmsg.Message) {
	if m.Kind != deliver.KindConvEvent {
		return
	}
	if c, ok := f.members.(interface{ Invalidate(conv string) }); ok {
		c.Invalidate(m.Conv)
	}
}

// eventTargets 返回会话事件必须额外通知的 uid(发起者与被操作者)。
//
// 这两个人可能已经不在成员表里了 —— 退群、被踢之后那条事件才通过
// outbox → raw → sequencer 到达这里,而成员状态在事务里早就改了。
// 只按成员表算,当事人永远看不到「你已被移出」。
//
// 解析失败返回 nil:body 不是 ConvEvent 说明上游把 kind 标错了,按普通
// 消息处理比让整条消息失败要好 —— 成员表那部分收件人仍然有效。
func eventTargets(m seqmsg.Message) []int64 {
	if m.Kind != deliver.KindConvEvent {
		return nil
	}
	var ev convv1.ConvEvent
	if err := proto.Unmarshal(m.Body, &ev); err != nil {
		return nil
	}
	out := make([]int64, 0, 2)
	for _, uid := range [2]int64{ev.GetActorUid(), ev.GetTargetUid()} {
		if uid > 0 && !slices.Contains(out, uid) {
			out = append(out, uid)
		}
	}
	return out
}

// routes 把 uid 列表折成「网关地址 → 该网关上的 uid」。
//
// 分批查 presence:一条万人大群的消息如果一次查完,单个 pipeline 的响应
// 就是十万个 field,内存和延迟都不可控。
func (f *Fanout) routes(ctx context.Context, uids []int64) (map[string][]int64, error) {
	routes := make(map[string][]int64, 8)
	for start := 0; start < len(uids); start += f.cfg.LookupBatch {
		end := min(start+f.cfg.LookupBatch, len(uids))
		found, err := f.presence.Lookups(ctx, uids[start:end])
		if err != nil {
			return nil, err
		}
		for uid, gateways := range found {
			for _, gw := range gateways {
				routes[gw] = append(routes[gw], uid)
			}
		}
	}
	return routes, nil
}

// pushAll 并行推给所有网关。
//
// 并发只发生在网关维度,同一条消息的所有网关推的是同一个 seq —— 它们之间
// 没有顺序可言,所以并发是安全的。网关数量是个位到几十,不需要额外的
// 并发上限。
func (f *Fanout) pushAll(ctx context.Context, m seqmsg.Message, routes map[string][]int64) {
	var wg sync.WaitGroup
	for gw, uids := range routes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pctx, cancel := context.WithTimeout(ctx, f.cfg.PushTimeout)
			defer cancel()

			res, err := f.client.Push(pctx, gw, m, uids)
			if err != nil {
				// 指数采样:一个网关挂掉时每条消息都会失败,逐条打会把日志
				// 淹没。1/2/4/8... 次各打一条,总数仍然在日志里。
				if n := f.c.PushErrors.Add(1); isPow2(n) {
					f.log.Warn("push failed",
						"gateway", gw, "conv", m.Conv, "seq", m.Seq,
						"uids", len(uids), "total_errors", n, "err", err)
				}
				return
			}
			f.c.Delivered.Add(int64(res.Delivered))
			f.c.Failed.Add(int64(res.Failed))
			f.c.Offline.Add(int64(res.Offline))
		}()
	}
	wg.Wait()
}

// isPow2 判断 n 是不是 2 的幂(1 也算)。用来做日志采样。
func isPow2(n int64) bool { return n > 0 && n&(n-1) == 0 }
