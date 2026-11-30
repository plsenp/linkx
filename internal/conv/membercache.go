package conv

import (
	"container/list"
	"context"
	"log/slog"
	"sync"
	"time"
)

// 群成员列表的进程内缓存。
//
// 为什么这个缓存不需要跨实例失效 —— 这是整个设计的支点,值得写清楚:
//
//	raw 的分区键是 conv(见 sequencer 的 producer),kafka-seq 沿用同一个
//	分区号,所以**一个会话的全部记录(用户消息 + 会话事件)落在同一个分区**,
//	由同一个 pusher 实例按 offset 顺序串行处理。因此:
//
//	  * 同一个 conv 的缓存只会被一个进程持有,不存在「两个实例各有一份、
//	    谁先看到变更」的问题;
//	  * 成员变更事件本身也在那条流里,有确定的 seq。pusher 看到事件的那一刻,
//	    就是「此后的消息必须重新查库」的那条分界线 —— 不需要 TTL 猜,也不需要
//	    广播。
//
// 所以失效是**事件驱动 + 单机内存**的,代价接近零。TTL 只是兜底:事件链路
// (outbox → relay → raw → sequencer → kafka-seq)任何一环长时间断了,或者
// 将来新增了某类成员变更却没在这条路径上处理,TTL 保证错误有界。
//
// 没有这层保证的话(比如哪天分区键改成随机),这个缓存会安静地退化成
// 「退群的人继续收消息」—— 用户看不出原因,而这是一条信息泄露。

// CachedMembers 是 GroupMembers 的装饰器。
//
// 它只缓存群会话。单聊在 Fanout 里由 conv_id 直接解析,根本不会调到这里。
type CachedMembers struct {
	inner      MemberSource
	ttl        time.Duration
	maxEntries int
	maxUIDs    int

	mu        sync.Mutex
	lru       *list.List // 最近使用在尾部
	items     map[string]*memberEntry
	totalUIDs int

	hits, misses, evictions int64
}

// MemberSource 是被装饰的成员查询。conv.Store 实现它。
//
// 单独定义而不是直接用 GroupMembers(pusher 包的接口):本包不该 import
// pusher,那会把「缓存」和「推送」绑在一起 —— 别的路径将来也要成员列表。
type MemberSource interface {
	ActiveMembers(ctx context.Context, conv string) ([]int64, error)
}

type memberEntry struct {
	conv    string
	uids    []int64
	expires time.Time
	elem    *list.Element
}

// CacheConfig 是缓存的容量与时效。
type CacheConfig struct {
	// Enabled 用指针区分「没配」和「配了 false」。零值视为开启:它不改
	// 语义,只省查询;但要能一键关掉 —— 排查「推给了退群的人」时,
	// 第一个要排除的嫌疑就是它。
	Enabled *bool
	// TTL 是兜底过期。它不是一致性的主要手段 —— 事件驱动的失效才是。
	// 设得再小也堵不住「事件还没到」的窗口,设得大一点只是省查询。
	TTL time.Duration
	// MaxEntries 是会话数上限。
	MaxEntries int
	// MaxUIDs 是所有缓存条目的 uid 总数上限。单独设一个是因为条目数的
	// 保护对超大群无效:100 个十万人的群只有 100 条,却是 800MB。
	MaxUIDs int
}

func (c CacheConfig) on() bool { return c.Enabled == nil || *c.Enabled }

// NewMemberSource 按配置返回成员查询:开着就包一层缓存,关着就返回 inner。
//
// 两个 cmd(pusher / core)都要这一段,放这里省得各写一份还写得不一样。
func NewMemberSource(inner MemberSource, cfg CacheConfig, log *slog.Logger) MemberSource {
	if !cfg.on() {
		log.Warn("群成员缓存已关闭:每条群消息都会查一次 conv_member")
		return inner
	}
	c := NewCachedMembers(inner, cfg)
	log.Info("群成员缓存已开启", "ttl", c.TTL(), "max_entries", c.maxEntries, "max_uids", c.maxUIDs)
	return c
}

func DefaultCacheConfig() CacheConfig {
	return CacheConfig{
		TTL:        30 * time.Second,
		MaxEntries: 4096,
		MaxUIDs:    2_000_000, // 约 16MB 的 int64
	}
}

func NewCachedMembers(inner MemberSource, cfg CacheConfig) *CachedMembers {
	d := DefaultCacheConfig()
	if cfg.TTL > 0 {
		d.TTL = cfg.TTL
	}
	if cfg.MaxEntries > 0 {
		d.MaxEntries = cfg.MaxEntries
	}
	if cfg.MaxUIDs > 0 {
		d.MaxUIDs = cfg.MaxUIDs
	}
	return &CachedMembers{
		inner:      inner,
		ttl:        d.TTL,
		maxEntries: d.MaxEntries,
		maxUIDs:    d.MaxUIDs,
		lru:        list.New(),
		items:      make(map[string]*memberEntry),
	}
}

// ActiveMembers 命中缓存就返回,否则查库。
//
// 返回的切片是缓存内部持有的,**调用方绝不能修改**。要往里面加人就自己
// copy 一份(Fanout 的 recipients 就是这么做的)。返回副本看着更安全,但
// 十万人的群每次推送 copy 800KB,那点安全买不起。
func (c *CachedMembers) ActiveMembers(ctx context.Context, convID string) ([]int64, error) {
	now := time.Now()

	c.mu.Lock()
	if e, ok := c.items[convID]; ok {
		if now.Before(e.expires) {
			c.lru.MoveToBack(e.elem)
			c.hits++
			uids := e.uids
			c.mu.Unlock()
			return uids, nil
		}
		// 过期就顺手删掉,别让它继续占着容量。
		c.removeLocked(e)
	}
	c.misses++
	c.mu.Unlock()

	// 查库在锁外:十万人的群要几十毫秒,拿着锁会把整个推送路径串起来。
	uids, err := c.inner.ActiveMembers(ctx, convID)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	// 双重检查:查库期间可能有另一个 goroutine 已经填好了。虽然当前
	// pusher 是单 goroutine 消费,但缓存不该依赖调用方的并发模型。
	if e, ok := c.items[convID]; ok && now.Before(e.expires) {
		return e.uids, nil
	}
	c.putLocked(convID, uids, now)
	return uids, nil
}

// Invalidate 丢掉一个会话的缓存。
//
// 由 pusher 在处理 conv_event 时调用。调用之后的下一次 ActiveMembers 会
// 重新查库 —— 这就是「事件之后的消息不会再推给已退群的人」的全部机制。
func (c *CachedMembers) Invalidate(convID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.items[convID]; ok {
		c.removeLocked(e)
	}
}

// TTL 返回实际生效的兜底过期时长。
func (c *CachedMembers) TTL() time.Duration { return c.ttl }

// Stats 返回命中统计。命中率长期低于一半说明 TTL 太短或者会话太分散,
// 这层缓存只是在烧内存。
func (c *CachedMembers) Stats() (hits, misses, evictions int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hits, c.misses, c.evictions
}

// Size 返回当前缓存的会话数与 uid 总数。
func (c *CachedMembers) Size() (convs, uids int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items), c.totalUIDs
}

// InvalidateAll 清空全部条目。
//
// rebalance(分区被回收)时调用:缓存的一致性前提是「一个 conv 只被一个
// 进程按序处理」,分区迁走再迁回后旧成员表可能已经过期(最长 TTL 30s),
// 窗口内会推给已退群的人 —— 注释里自己定义为信息泄露。清空的代价只是
// 重新查库,远小于泄露的代价。
func (c *CachedMembers) InvalidateAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.lru.Init()
	c.items = make(map[string]*memberEntry)
	c.totalUIDs = 0
	c.evictions += 0 // 不把 rebalance 清理计入淘汰:它是主动失效,不是容量压力
}

func (c *CachedMembers) putLocked(convID string, uids []int64, now time.Time) {
	// 覆盖前先摘掉旧条目:同一 conv 并发查询时可能两条在途,后写覆盖先写
	// 会留下悬挂的 LRU 节点(计数漂移、removeLocked 找不到)。当前 pusher
	// 单 goroutine 消费使这条不可达,属防御性清理。
	if old, ok := c.items[convID]; ok {
		c.removeLocked(old)
	}
	e := &memberEntry{conv: convID, uids: uids, expires: now.Add(c.ttl)}
	e.elem = c.lru.PushBack(e)
	c.items[convID] = e
	c.totalUIDs += len(uids)

	// 先按条目数淘汰,再按 uid 总数淘汰。两个上限都要,原因见 CacheConfig。
	for len(c.items) > c.maxEntries || c.totalUIDs > c.maxUIDs {
		front := c.lru.Front()
		if front == nil {
			return
		}
		old := front.Value.(*memberEntry)
		// 只有比当前这条更老的才值得为它牺牲容量。当前这条自己就超限时,
		// 也该淘汰 —— 否则循环退不出去。
		if old == e && len(c.items) == 1 {
			c.removeLocked(e)
			return
		}
		c.removeLocked(old)
		c.evictions++
	}
}

func (c *CachedMembers) removeLocked(e *memberEntry) {
	c.lru.Remove(e.elem)
	delete(c.items, e.conv)
	c.totalUIDs -= len(e.uids)
	if c.totalUIDs < 0 {
		c.totalUIDs = 0
	}
}
