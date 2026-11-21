package ingress

import (
	"context"
	"time"

	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

// AdminRevokeRulesConfig 是 AdminRevokeRules 的依赖。
type AdminRevokeRulesConfig struct {
	Targets TargetLoader

	// Window 是后台可撤回的时间范围,默认 90 天(热表保留期)。
	//
	// 这不是产品偏好,是架构边界。超过热窗口的消息已经归档:热表查不到行,
	// 判定就无从做起,更无法保证「撤回之后冷读不会返回原文」—— 那个保证
	// 靠的是「目标一定还在热表里」这个前提。放开它得先解决归档对象的
	// 重写或读时遮蔽,是另一个量级的工程。
	Window time.Duration

	// Attempts / Interval 同 RevokeRules:一条刚发出来就被举报的消息,
	// 撤回请求可能跑在 store 落库之前。
	Attempts int
	Interval time.Duration

	Now   func() time.Time
	Sleep func(context.Context, time.Duration)
}

// AdminRevokeRules 判定管理后台的撤回。
//
// 与 RevokeRules 的差别只有三处,但都不是「加个参数」能表达的:
//
//   - **没有归属判定。** 后台就是能撤任何人的,这是它的职责。
//   - **窗口是热窗口(90 天)**,不是 2 分钟。被举报、审核漏掉的消息,
//     不可能都在两分钟内被发现。
//   - **查不到行 = 不在热区**,按业务拒绝返回(REVOKE_NOT_FOUND),而不是
//     本人撤回那种「可能还没落库,你重试」。2 分钟的窗口下,查不到几乎总是
//     时序;90 天的窗口下,查不到几乎总是真的没了。
type AdminRevokeRules struct {
	targets  TargetLoader
	window   time.Duration
	attempts int
	interval time.Duration
	now      func() time.Time
	sleep    func(context.Context, time.Duration)
}

func NewAdminRevokeRules(cfg AdminRevokeRulesConfig) *AdminRevokeRules {
	r := &AdminRevokeRules{
		targets:  cfg.Targets,
		window:   cfg.Window,
		attempts: cfg.Attempts,
		interval: cfg.Interval,
		now:      cfg.Now,
		sleep:    cfg.Sleep,
	}
	if r.window <= 0 {
		r.window = 90 * 24 * time.Hour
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

// Check 实现 AdminRevokePolicy。
func (r *AdminRevokeRules) Check(ctx context.Context, req *ingressv1.AdminRevokeRequest) (RevokeTarget, error) {
	m, ok, err := waitTarget(ctx, r.targets, req.GetConv(), req.GetTargetSeq(),
		r.attempts, r.interval, r.sleep)
	if err != nil {
		return RevokeTarget{}, err
	}
	if !ok {
		// 归档的、删掉的、从来没有过的,在这一层是同一件事:热表里没有这行。
		return RevokeTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_REVOKE_NOT_FOUND,
			"target is not in the hot window (archived or never existed)")
	}

	// 只允许移除用户消息。事件与撤回记录都不能被「移除」:前者会让客户端
	// 漏掉一次状态变更,后者会让原文复活 —— 后台把一条撤回删掉,等于
	// 把已被处理的内容重新放出来。
	if m.Kind != "" {
		return RevokeTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED,
			"only user messages can be removed")
	}

	// 窗口用消息的 ts 而不是落库时间:后者取决于 store 的消费延迟,
	// 一条积压时落库的老消息会被错判成「刚发的」。
	if age := r.now().UnixMilli() - m.Ts; age > r.window.Milliseconds() {
		return RevokeTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_REVOKE_EXPIRED,
			"message is outside the moderation window")
	}

	return RevokeTarget{Seq: m.Seq, Sender: m.Sender}, nil
}
