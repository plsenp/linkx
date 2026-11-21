package ingress

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/plsenp/linkx/internal/seqmsg"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

// ErrTargetNotStored 表示被撤回的消息还没有落库。
//
// 它不该被当成业务拒绝。`SendAck` 的语义是「seq 已分配」,**不是**「已落库」:
// 落库是 store 消费者的事,两者之间有一个几十毫秒的窗口。用户点完发送立刻
// 撤回,撤回请求完全可能跑在落库前面 —— 这是「刚发出去就想撤」这个最主要
// 用法的必经路径,不是边缘情况。
//
// 所以它按可重试处理(调用方退避重发同一个 cmid 是安全的),并且 RevokeRules
// 自己会先等一小会儿,把这段窗口吃掉。
var ErrTargetNotStored = errors.New("ingress: revoke target is not stored yet")

// TargetLoader 读被撤回消息的权威行。
//
// 第二个返回值为 false 表示这一行还不存在(见 ErrTargetNotStored)。「不存在」
// 和「查不出来」必须分开:前者是时序,后者是故障,两者的重试语义不同。
// *store.Store 满足这个接口。
type TargetLoader interface {
	LoadTarget(ctx context.Context, convID string, seq int64) (seqmsg.Message, bool, error)
}

// RevokeTarget 是被撤回消息的权威信息,撤回记录的正文由它构造。
type RevokeTarget struct {
	Seq    int64
	Sender int64
}

// waitTarget 读目标行,给它 attempts-1 次重试的时间落库。
//
// 本人撤回与后台撤回共用它,但「等不到」的含义不同:前者说明 store 落后了
// 或者这条根本不存在(二分不出来),后者说明消息已经归档或确实不存在。
// 判定留各自的规则做,这里只负责「等够了没有」。
func waitTarget(ctx context.Context, targets TargetLoader, conv string, seq int64,
	attempts int, interval time.Duration, sleep func(context.Context, time.Duration),
) (seqmsg.Message, bool, error) {
	var (
		m  seqmsg.Message
		ok bool
	)
	for i := 0; i < attempts; i++ {
		if i > 0 {
			sleep(ctx, interval)
		}
		var err error
		m, ok, err = targets.LoadTarget(ctx, conv, seq)
		if err != nil {
			return seqmsg.Message{}, false, fmt.Errorf("load revoke target: %w", err)
		}
		if ok {
			return m, true, nil
		}
		if ctx.Err() != nil {
			// 调用方已经走了(网关超时、连接断开),不必再等。
			return seqmsg.Message{}, false, ctx.Err()
		}
	}
	return m, false, nil
}

// RevokeRulesConfig 是 RevokeRules 的依赖。
type RevokeRulesConfig struct {
	Targets TargetLoader

	// Window 是撤回时间窗口,默认 2 分钟。
	//
	// 它不只是产品规则,还有架构含义:窗口远小于热表保留期(90 天)意味着
	// 「撤回一条已归档的消息」这个未定义行为被天然排除了 —— 已归档的消息
	// 不在热表里,连判定都做不了。放开窗口之前先回答:撤回冷区消息时,
	// 已生成的导出对象要不要重做?那是另一个量级的工程。
	Window time.Duration

	// Attempts / Interval 控制「等落库」的重试。默认 4 次、间隔 40ms,
	// 即最多多花 120ms 等 store 追上。撤回不是热路径(相比发消息),
	// 这点等待换掉一整类随机失败。
	Attempts int
	Interval time.Duration

	Now   func() time.Time
	Sleep func(context.Context, time.Duration)
}

// RevokeRules 判定一条撤回能不能发生。
//
// 它比 Validator 多做一件事:返回被撤回消息的权威信息。撤回记录的正文由
// 服务端构造(客户端只知道 target_seq,不知道 target_sender),所以判定和
// 取数是同一次读库,不拆成两步。
type RevokeRules struct {
	targets  TargetLoader
	window   time.Duration
	attempts int
	interval time.Duration
	now      func() time.Time
	sleep    func(context.Context, time.Duration)
}

func NewRevokeRules(cfg RevokeRulesConfig) *RevokeRules {
	r := &RevokeRules{
		targets:  cfg.Targets,
		window:   cfg.Window,
		attempts: cfg.Attempts,
		interval: cfg.Interval,
		now:      cfg.Now,
		sleep:    cfg.Sleep,
	}
	if r.window <= 0 {
		r.window = 2 * time.Minute
	}
	if r.attempts <= 0 {
		r.attempts = 4
	}
	if r.interval <= 0 {
		r.interval = 40 * time.Millisecond
	}
	if r.now == nil {
		r.now = time.Now
	}
	if r.sleep == nil {
		r.sleep = sleepCtx
	}
	return r
}

// Check 实现 RevokePolicy。
//
// 判定顺序:存不存在 → 是不是用户消息 → 是不是你的 → 在不在窗口内。
// 顺序不是随意排的:
//   - 类型在归属之前:一条 conv_event 的 sender 是发起者,「是不是你的」
//     对它没有意义,先判归属会给出误导性的原因。
//   - 归属在窗口之前:不是你的消息,就不该顺带告诉调用方「它过期了没有」。
func (r *RevokeRules) Check(ctx context.Context, req *ingressv1.RevokeRequest) (RevokeTarget, error) {
	m, ok, err := waitTarget(ctx, r.targets, req.GetConv(), req.GetTargetSeq(),
		r.attempts, r.interval, r.sleep)
	if err != nil {
		return RevokeTarget{}, err
	}
	if !ok {
		return RevokeTarget{}, ErrTargetNotStored
	}

	// 只允许撤回用户消息。事件与撤回记录都不是「一条可以消失的消息」:
	// 撤回一条 conv_event 等于让客户端漏掉一次状态变更,撤回一条撤回
	// 记录则会让原消息凭空复活。
	if m.Kind != "" {
		return RevokeTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED,
			fmt.Sprintf("seq %d is a %q record, not a user message", m.Seq, m.Kind))
	}

	if m.Sender != req.GetUid() {
		return RevokeTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED,
			"you can only revoke your own messages")
	}

	// 用消息的 ts(sequencer 的时间包络)而不是落库时间:后者取决于 store
	// 的消费延迟,一条积压时落库的消息会被错误地判成「刚发的」。
	// 两者的时钟都是同一套 NTP,窗口是分钟级,秒级偏差不影响结论。
	if age := r.now().UnixMilli() - m.Ts; age > r.window.Milliseconds() {
		return RevokeTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_REVOKE_EXPIRED,
			fmt.Sprintf("revoke window is %s, message is %s old", r.window, time.Duration(age)*time.Millisecond))
	}

	return RevokeTarget{Seq: m.Seq, Sender: m.Sender}, nil
}

// sleepCtx 是可被取消的等待。
func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
