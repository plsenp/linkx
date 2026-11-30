package ingress

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/plsenp/linkx/internal/conv"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// Status 是校验需要读的会话状态。*conv.Store 满足它。
//
// 接口定义在消费方(这里)而不是实现方,是为了让 Rules 的测试不必拉起 PG。
//
// 注意它只有读方法:状态的写入属于会话服务,不属于投递路径。
// 校验绝不会为了放行一条消息而修改状态。
type Status interface {
	// LoadMemberView 返回会话与该用户的成员状态。
	// 会话不存在时返回 conv.ErrConvNotFound。
	LoadMemberView(ctx context.Context, convID string, uid int64) (conv.MemberView, error)

	// Banned 判断用户在该毫秒时刻是否处于封禁中。
	Banned(ctx context.Context, uid int64, nowMS int64) (bool, error)
	// LoadMemberViewWithBan 是群聊路径的合并查询:一次往返拿到成员视图
	// 与封禁状态(语义与 Banned + LoadMemberView 两步一致)。
	LoadMemberViewWithBan(ctx context.Context, convID string, uid, nowMS int64) (conv.MemberView, bool, error)
}

// RulesConfig 是 Rules 的依赖。
type RulesConfig struct {
	Status Status
	// Now 默认 time.Now,测试用来固定时间。
	Now func() time.Time
}

// Rules 是投递前的业务校验,实现 Validator。
//
// 判定顺序是有讲究的:封禁 → 单聊 → 群。封禁排在最前,因为它是全局的,
// 与具体会话无关;单聊排第二,因为它不需要查库,可以在最常见的路径上
// 省掉一次往返。
type Rules struct {
	st  Status
	now func() time.Time
}

func NewRules(cfg RulesConfig) *Rules {
	r := &Rules{st: cfg.Status, now: cfg.Now}
	if r.now == nil {
		r.now = time.Now
	}
	return r
}

// Validate 判定这条消息能不能发。
//
// 两类失败必须分开:
//   - 返回 *BusiRejection:确定不该发,调用方不得重试;
//   - 返回其他 error:状态查不出来(数据库抖动),调用方应退避重试。
//
// 混在一起的后果是:数据库抖一下,用户的消息被判为「不在群里」。
//
// content 参数在这里用不上:判定「能不能发」只取决于会话状态,与发了什么
// 无关。内容合规性由 ContentRules 判,两者分开是为了让依赖与开关各自独立。
func (r *Rules) Validate(ctx context.Context, env Envelope, _ *msgv1.Content) error {
	uid := env.UID
	convID := env.Conv
	now := r.now().UnixMilli()

	// 1. 单聊:类型由 conv_id 格式推导,不查库,只需要全局封禁判断。
	//
	// 单聊不落表:任何两个用户之间都可以发消息,会话是隐式的。所以这里
	// 唯一的规则是「你必须是双方之一」。伪造别人的 conv_id 只会让自己被拒。
	if a, b, ok := conv.ParsePair(convID); ok {
		banned, err := r.st.Banned(ctx, uid, now)
		if err != nil {
			return fmt.Errorf("check ban: %w", err)
		}
		if banned {
			return reject(ingressv1.BusiCode_BUSI_CODE_BLOCKED, "user is banned")
		}
		if uid != a && uid != b {
			return reject(ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP,
				"not a participant of this conversation")
		}
		return nil
	}

	// 2. 群聊:一次往返同时拿到封禁与成员视图(合并查询,见
	// LoadMemberViewWithBan)。封禁判定必须先于成员判定 —— 与原来的
	// 两步版本语义一致。
	v, banned, err := r.st.LoadMemberViewWithBan(ctx, convID, uid, now)
	if err != nil && !errors.Is(err, conv.ErrConvNotFound) {
		return fmt.Errorf("load member view: %w", err)
	}
	if banned {
		return reject(ingressv1.BusiCode_BUSI_CODE_BLOCKED, "user is banned")
	}
	if errors.Is(err, conv.ErrConvNotFound) {
		return reject(ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND, "conversation not found")
	}
	if err != nil {
		return fmt.Errorf("load member view: %w", err)
	}

	if v.ConvState != conv.ConvNormal {
		// 已解散。与「不存在」用同一个码:对发送方而言结果一样,都是发不了。
		return reject(ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND, "conversation is dissolved")
	}
	switch v.MemberState {
	case conv.MemberLeft:
		return reject(ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP, "you have left this conversation")
	case conv.MemberKicked:
		return reject(ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP, "you were removed from this conversation")
	case conv.MemberActive:
		// 唯一放行的状态,继续判断禁言。
	default:
		// memberNone:从没有过成员记录。
		return reject(ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP, "not a member of this conversation")
	}

	if v.MutedUntil > now {
		// 带上截止时间,客户端可以直接倒计时,不用再猜。
		return reject(ingressv1.BusiCode_BUSI_CODE_MUTED,
			fmt.Sprintf("muted until %d", v.MutedUntil))
	}
	return nil
}

func reject(code ingressv1.BusiCode, msg string) error {
	return &BusiRejection{Code: code, Msg: msg}
}
