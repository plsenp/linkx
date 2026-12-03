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
//     放弃这一批并提交 offset。理由同上 —— 卡住分区会让整批消息滞留。
//     注意 franz-go 没有 max.poll.interval:组管理与 poll 解耦,长时间不 poll
//     不会被踢出消费组,真正的问题是处理/提交停滞(以及 rebalance 时未提交
//     批被新 owner 重读)。所以预算是为了「别让一个坏批次拖住整个分区」,
//     不是为了「别被踢」。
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

	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/seqmsg"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// StageObserver 观测一次处理的各阶段耗时。nil 表示不观测(默认)。
//
// 接口定义在本包而不是直接依赖 obs:pusher 不该因为埋点而链接
// Prometheus(与 authcontract 同样的取舍 —— 依赖方向指向中立契约)。
// 阶段名见 Stage* 常量;直方图在 wire 层注册(pusher_stage_seconds)。
type StageObserver interface {
	Observe(stage string, d time.Duration)
}

// 阶段名是指标标签的取值,不允许改名(告警/面板按它们筛选)。
const (
	StageRecipients = "recipients" // 算收件人(单聊解析 / 群成员缓存或 DB)
	StageRoutes     = "routes"     // 查在线(Redis)
	StagePush       = "push"       // 网关 Push RPC(同步等返回)
	StageTotal      = "total"      // 整个 Deliver/DeliverBatch
)

// Config 是 Fanout 与 Consumer 共用的参数。
type Config struct {
	// LookupBatch 是 presence 批量查询一片多少个 uid,默认 500。
	// 太小会让往返次数上去,太大会让单次 pipeline 的响应体过大。
	LookupBatch int
	// LookupConcurrency 是同时查几片 presence,默认 4。
	//
	// 它治的不是「Redis 慢」,是「往返次数线性累加」:十万人群 200 片,
	// 串行就是 200 个 RTT 串起来。实测(单 Redis、10 万成员、1 万在线)
	// 串行 201ms,4 路并发 43ms,8 路 37ms —— 再加就平了。Redis 是单线程,
	// 并发只用来填满往返间隙,开太多只会增加调度和内存峰值。
	LookupConcurrency int
	// BatchConcurrency 是一批记录内「不同会话」的并行处理度,默认 8。
	//
	// 批内处理原本是单 goroutine 串行:每个 conv 的 DeliverBatch 要同步等
	// Redis(presence)+ 网关 Push RPC,一条 0.5ms 的往返串起来就是单实例
	// 吞吐天花板(~2.7k msg/s,见 docs/bench.md)。不同 conv 之间没有顺序
	// 依赖,可以并行;同 conv 仍由组内串行保证有序。
	//
	// 注意它只决定「组间并行度」,不改变 offset 提交语义:提交仍是整批
	// barrier 之后的单点提交(Kafka offset 是分区位置,不能按 conv 跳)。
	BatchConcurrency int
	// PushTimeout 是单次 Push RPC 的超时,默认 3s。
	// 它只覆盖「网关把帧塞进各连接的队列」,不等待客户端收到。
	PushTimeout time.Duration
	// RouteTimeout 是「查成员 + 查在线」的时间预算,默认 5s。
	// 与 PushTimeout 分开:这两个阶段失败的性质不同。
	RouteTimeout time.Duration
	// RetryBudget 是一批记录在「路由失败」时放弃重试前的总时限,默认 2m。
	// 它与 Kafka 的 max.poll.interval 无关(franz-go 没有这个配置,也不会因
	// 长时间不 poll 把成员踢出组);它的作用是不让一个持续失败的路由把
	// 分区无限拖住。
	RetryBudget time.Duration
	// PushBudget 是一批记录「推送阶段」的总时限(含重试),默认 30s。
	//
	// 单个网关黑洞时,pushAll 对每条消息同步等 PushTimeout(3s);一批几百条
	// 就能让实例数分钟不 poll、不提交。超过这个预算就放弃本批剩余推送并
	// 提交 offset —— 消息仍在 conv_msg,客户端重连按 seq 拉历史会补齐。
	PushBudget time.Duration
	// MaxPollRecords 是单次 poll 最多取多少条,默认 500。
	// 限批是为了让「一批处理多久」有上界:不限批时一个积压分区一次能拉回
	// 上万条,单批耗时会随积压线性放大。
	MaxPollRecords int
	// Observer 观测各阶段耗时;nil = 关闭(测试与不接指标的部署)。
	// 它只做观测,不影响任何行为。
	Observer StageObserver
	// Offline 是离线触达事件的发布端。nil 表示不发(只保留计数):
	// 没有接推送网关的部署不需要它,不影响消息投递。
	Offline OfflinePublisher
	Logger  *slog.Logger
}

func (c *Config) setDefaults() {
	if c.LookupBatch <= 0 {
		c.LookupBatch = 500
	}
	if c.LookupConcurrency <= 0 {
		c.LookupConcurrency = 4
	}
	if c.BatchConcurrency <= 0 {
		c.BatchConcurrency = 8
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
	if c.PushBudget <= 0 {
		c.PushBudget = 30 * time.Second
	}
	if c.MaxPollRecords <= 0 {
		c.MaxPollRecords = 500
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
	Messages atomic.Int64 // 处理过的消息数(不含畸形记录)
	// Batches 是「算出收件人的次数」。Messages/Batches 就是平均批大小:
	// 长期接近 1 说明攒批没起作用(消费跟不上生产时才会变大)。
	Batches    atomic.Int64
	Invalid    atomic.Int64 // 畸形的 kafka 记录,已跳过
	Recipients atomic.Int64 // 累计收件人 uid 数
	NoRoute    atomic.Int64 // 收件人全部离线的消息数

	Delivered atomic.Int64 // 成功入队的连接数(网关回报)
	Failed    atomic.Int64 // 入队失败的连接数(网关回报)
	Offline   atomic.Int64 // 网关找不到连接的 uid 数(presence 脏数据信号）

	PushErrors  atomic.Int64 // Push RPC 失败次数
	RouteErrors atomic.Int64 // 成员查询 / 在线查询失败次数
	Dead        atomic.Int64 // 路由重试预算耗尽被放弃的消息数
	// BudgetExhausted 是推送预算耗尽、放弃本批剩余推送的消息数。
	// 与 Dead 分开:Dead 是「谁该收都没算出来」,这个是「推了但没推完」。
	BudgetExhausted atomic.Int64

	OfflineEvents atomic.Int64 // 发出的离线触达事件数
}

// Stats 是 Counters 的快照。
type Stats struct {
	Messages    int64
	Batches     int64
	Invalid     int64
	Recipients  int64
	NoRoute     int64
	Delivered   int64
	Failed      int64
	Offline     int64
	PushErrors  int64
	RouteErrors int64
	Dead        int64
	// BudgetExhausted 是「推送预算耗尽、放弃本批剩余推送」的累计消息数。
	// 它与 Dead(路由重试预算耗尽)分开:前者是「推了但没推完」,后者是
	// 「谁该收都没算出来」。
	BudgetExhausted int64

	// OfflineEvents 是发给推送网关的离线触达事件数(按收件人计)。
	OfflineEvents int64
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

// observe 记录一个阶段的耗时。observer 为 nil 时几乎零开销(一次判空)。
func (f *Fanout) observe(stage string, d time.Duration) {
	if f.cfg.Observer != nil {
		f.cfg.Observer.Observe(stage, d)
	}
}

// Stats 返回计数快照。
func (f *Fanout) Stats() Stats {
	return Stats{
		Messages:        f.c.Messages.Load(),
		Batches:         f.c.Batches.Load(),
		Invalid:         f.c.Invalid.Load(),
		Recipients:      f.c.Recipients.Load(),
		NoRoute:         f.c.NoRoute.Load(),
		Delivered:       f.c.Delivered.Load(),
		Failed:          f.c.Failed.Load(),
		Offline:         f.c.Offline.Load(),
		PushErrors:      f.c.PushErrors.Load(),
		RouteErrors:     f.c.RouteErrors.Load(),
		Dead:            f.c.Dead.Load(),
		BudgetExhausted: f.c.BudgetExhausted.Load(),
		OfflineEvents:   f.c.OfflineEvents.Load(),
	}
}

// DeliverBatch 推送同一会话的一批消息。
//
// 与逐条 Deliver 的唯一差别是:**收件人与在线状态只解析一次**。同一会话
// 的连续用户消息,收件人是同一批人、在线状态也是同一份快照,所以 N 条消息
// 的成本从 N 次 presence 查询降到 1 次。
//
// 收益取决于批有多大。实测(一万人群、单 Redis):稳态下 kafka 的一次 poll
// 平均拿到 2 条同一会话的记录,积压时 p90 四百多条 —— 稳态省一半,积压时
// 几乎全免。所以它不需要引入时间窗口去「等」,用 poll 的天然批次就够了。
//
// 调用方必须保证:
//   - 批内是同一个 conv
//   - 按 seq 升序
//   - 不含 conv_event —— 它会改变成员集合,前后的收件人不同
//
// 违反时本方法退回逐条处理:正确但慢,不会推错人。
func (f *Fanout) DeliverBatch(ctx context.Context, msgs []seqmsg.Message) error {
	switch len(msgs) {
	case 0:
		return nil
	case 1:
		return f.Deliver(ctx, msgs[0])
	}

	for _, m := range msgs {
		if m.Kind == deliver.KindConvEvent || m.Conv != msgs[0].Conv {
			// 调用方没切干净。逐条走,语义一定对 —— 事件会正确失效缓存,
			// 跨会话也不会把 A 的收件人用到 B 上。
			for _, mm := range msgs {
				if err := f.Deliver(ctx, mm); err != nil {
					return err
				}
			}
			return nil
		}
	}

	start := time.Now()
	if f.cfg.Observer != nil {
		defer func() { f.observe(StageTotal, time.Since(start)) }()
	}
	f.c.Batches.Add(1)

	// 查成员与查在线共用一份预算,理由同 Deliver。
	rctx, rcancel := context.WithTimeout(ctx, f.cfg.RouteTimeout)
	defer rcancel()

	// 用第一条算收件人:批内没有事件,成员集合在整批内是同一个。
	recStart := time.Now()
	uids, err := f.recipients(rctx, msgs[0])
	f.observe(StageRecipients, time.Since(recStart))
	if err != nil {
		f.c.RouteErrors.Add(1)
		return err
	}
	if len(uids) == 0 {
		// 空群:唯一成员刚退群,或有人的事件比这更早。不是错误。
		return nil
	}
	// 按消息数累计,与逐条路径保持同一口径(消息数 × 收件人数),
	// 否则拿这两个数做比值会突然失真。
	f.c.Recipients.Add(int64(len(uids)) * int64(len(msgs)))

	routeStart := time.Now()
	routes, err := f.routes(rctx, uids)
	f.observe(StageRoutes, time.Since(routeStart))
	if err != nil {
		f.c.RouteErrors.Add(1)
		return err
	}
	offline := offlineUids(uids, routes)
	f.notifyBatchOffline(msgs, offline)
	if len(routes) == 0 {
		// 全员离线。这一批都不用推,但离线触达已经发出去了。
		f.c.Messages.Add(int64(len(msgs)))
		f.c.NoRoute.Add(int64(len(msgs)))
		return nil
	}

	// 逐条推、不跨消息并发:同一会话的多条消息必须按 seq 顺序到达客户端。
	// 扇出本身已经按网关并行了,这里的串行只发生在消息之间。
	pushStart := time.Now()
	for _, m := range msgs {
		f.c.Messages.Add(1)
		f.pushAll(ctx, m, routes)
	}
	f.observe(StagePush, time.Since(pushStart))
	return nil
}

// Deliver 推一条消息。返回 error 表示「谁该收这条消息」这一步没算出来,
// 调用方可以重试;推送本身的失败只计数,不返回。
//
// 区分这两类是因为它们的后果不同:收件人算不出来时这条消息一条都没推,
// 重试有意义;而某个网关推失败时,其他网关已经收到了,重试整条只会造成
// 重复推送 —— 客户端按 seq 去重,但那是不必要的流量。
//
// 批量出行时用 DeliverBatch,它把「算谁该收」这一步摊到多条消息上。
func (f *Fanout) Deliver(ctx context.Context, m seqmsg.Message) error {
	start := time.Now()
	if f.cfg.Observer != nil {
		defer func() { f.observe(StageTotal, time.Since(start)) }()
	}
	f.c.Batches.Add(1)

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

	recStart := time.Now()
	uids, err := f.recipients(rctx, m)
	f.observe(StageRecipients, time.Since(recStart))
	if err != nil {
		f.c.RouteErrors.Add(1)
		return err
	}
	if len(uids) == 0 {
		// 空群:唯一成员刚退群,或有人的事件比这更早。不是错误。
		return nil
	}
	f.c.Recipients.Add(int64(len(uids)))

	routeStart := time.Now()
	routes, err := f.routes(rctx, uids)
	f.observe(StageRoutes, time.Since(routeStart))
	if err != nil {
		f.c.RouteErrors.Add(1)
		return err
	}
	f.c.Messages.Add(1)
	offline := offlineUids(uids, routes)
	f.notifyOffline(m, offline)
	if len(routes) == 0 {
		// 全员离线。这是常态(大部分用户大部分时间不在线),不是错误。
		f.c.NoRoute.Add(1)
		return nil
	}

	// 推送用原 ctx:每个网关各自有 PushTimeout,不该被路由阶段的预算卡住。
	pushStart := time.Now()
	f.pushAll(ctx, m, routes)
	f.observe(StagePush, time.Since(pushStart))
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
// 分批并发查 presence。串行版本的成本是「批次数 × RTT」线性累加:十万人群
// 分成 200 片,每片一次 DoMulti,加起来就是 200 个往返串成一条链。并发做
// 只改变这一点 —— 总命令数没变,Redis 的 CPU 时间也没变,省下的是排队。
//
// 所以它对小群几乎无感(一两片,本来就是一个往返),对大群才有意义。
func (f *Fanout) routes(ctx context.Context, uids []int64) (map[string][]int64, error) {
	batches := (len(uids) + f.cfg.LookupBatch - 1) / f.cfg.LookupBatch

	// 单片不起 goroutine:绝大多数消息是小群,为它们调度一轮 goroutine
	// 的收益抵不上开销,而且单批路径没有合并和错误抢占的额外代码。
	if batches <= 1 {
		found, err := f.presence.Lookups(ctx, uids)
		if err != nil {
			return nil, err
		}
		return byGateway(found), nil
	}

	// 第一个错误就取消其余批次:后面的失败大概率同因(Redis 挂了),
	// 跑完也不会成功,而调用方只消费第一个 error。
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var (
		mu       sync.Mutex
		merged   = make(map[string][]int64, 8)
		firstErr error
		next     atomic.Int64
		wg       sync.WaitGroup
	)

	// 原子抢批次而不是预先把切片分给每个 worker:各批的耗时不一样
	// (Redis 是单线程,先到的先被服务),动态分配让快的 worker 多干。
	workers := min(f.cfg.LookupConcurrency, batches)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx := int(next.Add(1)) - 1
				if idx >= batches || wctx.Err() != nil {
					return
				}
				start := idx * f.cfg.LookupBatch
				end := min(start+f.cfg.LookupBatch, len(uids))

				found, err := f.presence.Lookups(wctx, uids[start:end])

				mu.Lock()
				if err != nil {
					if firstErr == nil {
						firstErr = err
						cancel()
					}
					mu.Unlock()
					return
				}
				// 合并放在锁内、byGateway 之后:锁的持有时间是一批的
				// 折叠开销(几百次 map 操作),不是整个 Lookups。
				for gw, part := range byGateway(found) {
					merged[gw] = append(merged[gw], part...)
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	return merged, nil
}

// byGateway 把一次 presence 查询结果按网关折叠。
//
// 同一网关内的 uid 顺序不确定(并发合并的产物)。这不影响正确性:
// 网关侧 Push 按 uid 去重后广播,列表顺序没有语义。
func byGateway(found map[int64][]string) map[string][]int64 {
	out := make(map[string][]int64, 8)
	for uid, gws := range found {
		for _, gw := range gws {
			out[gw] = append(out[gw], uid)
		}
	}
	return out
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
