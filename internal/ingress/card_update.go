package ingress

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/proto/linkx/ingress/v1"
	"github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// CardTarget 是被更新卡片消息的权威信息。
type CardTarget struct {
	Seq    int64
	Sender int64
}

// CardUpdatePolicy 判定一次卡片状态更新能不能发生,并给出卡片消息的权威信息。
//
// 与 RevokePolicy 同一位置:校验必须发生在写 raw 之前 —— 否则会往流里写入
// 一条指向不存在卡片(或别人卡片)的状态,客户端按 target_seq 合并时会出
// 现「状态挂到不存在的卡片上」的脏数据。
type CardUpdatePolicy interface {
	Check(ctx context.Context, req *ingressv1.UpdateCardStateRequest) (CardTarget, error)
}

// CardUpdateRulesConfig 是 CardUpdateRules 的依赖。
type CardUpdateRulesConfig struct {
	Targets TargetLoader

	// Attempts / Interval 控制「等落库」的重试(与撤回同一档参数)。
	Attempts int
	Interval time.Duration
	Sleep    func(context.Context, time.Duration)
}

// CardUpdateRules 用消息表判定卡片更新。
//
// 规则(顺序即语义):
//  1. target_seq 必须存在(等落库几次,同撤回);
//  2. 必须是用户消息(kind 为空)—— 不能往 conv_event/revoke/card_update
//     上再挂状态;
//  3. body 必须解得出 Content.card,且(请求带了 card_id 时)card_id 一致;
//  4. 归属由调用方(Service.UpdateCardState)按 caller uid 校验,这里只返回
//     sender。
//
// revision 单调性不在这里校验:linkx 没有卡片状态表,权威版本归业务系统;
// 客户端侧按 revision 做「更大才应用」的兜底。
type CardUpdateRules struct {
	targets  TargetLoader
	attempts int
	interval time.Duration
	sleep    func(context.Context, time.Duration)
}

// NewCardUpdateRules 构造规则。
func NewCardUpdateRules(cfg CardUpdateRulesConfig) *CardUpdateRules {
	r := &CardUpdateRules{
		targets:  cfg.Targets,
		attempts: cfg.Attempts,
		interval: cfg.Interval,
		sleep:    cfg.Sleep,
	}
	if r.attempts <= 0 {
		r.attempts = 4
	}
	if r.interval <= 0 {
		r.interval = 40 * time.Millisecond
	}
	if r.sleep == nil {
		r.sleep = sleepCtx
	}
	return r
}

// Check 实现 CardUpdatePolicy。
func (r *CardUpdateRules) Check(ctx context.Context, req *ingressv1.UpdateCardStateRequest) (CardTarget, error) {
	m, ok, err := waitTarget(ctx, r.targets, req.GetConv(), req.GetTargetSeq(),
		r.attempts, r.interval, r.sleep)
	if err != nil {
		return CardTarget{}, err
	}
	if !ok {
		return CardTarget{}, ErrTargetNotStored
	}
	if m.Kind != "" {
		return CardTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED,
			fmt.Sprintf("seq %d is a %q record, not a card message", m.Seq, m.Kind))
	}
	var content msgv1.Content
	if err := proto.Unmarshal(m.Body, &content); err != nil {
		return CardTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED,
			"target message is not a valid content")
	}
	card := content.GetCard()
	if card == nil {
		return CardTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED,
			fmt.Sprintf("seq %d is not a card message", m.Seq))
	}
	if req.GetCardId() != "" && card.GetCardId() != req.GetCardId() {
		return CardTarget{}, reject(ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED,
			fmt.Sprintf("card_id mismatch: message has %q, request has %q", card.GetCardId(), req.GetCardId()))
	}
	return CardTarget{Seq: m.Seq, Sender: m.Sender}, nil
}
