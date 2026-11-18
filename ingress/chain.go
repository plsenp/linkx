package ingress

import (
	"context"

	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// Chain 按顺序执行多个校验器,首个错误短路。它自己也是 Validator,
// 所以可以嵌套(一个 chain 里放另一个 chain)。
//
// 顺序是有语义的,不是随便排:
//   - 先判「你是谁、能不能发」(Rules),再判「发的东西合不合规」(ContentRules)。
//     反过来的话,一个不在群里的人发超长文本会先收到「文本太长」,而真正的
//     问题是他根本发不了 —— 错误信息误导用户,也误导排查的人。
//   - 便宜的排前面。Rules 要查 PG(两次点查),ContentRules 只读内存。
//
// 短路而不是「跑完收集所有错误」:调用方只能展示一条,收集其余的只是把
// 延迟做长。
type Chain []Validator

// Validate 实现 Validator。
func (c Chain) Validate(ctx context.Context, req *ingressv1.SendRequest, content *msgv1.Content) error {
	for _, v := range c {
		if v == nil {
			// 允许配置里留空槽,省得调用方组装时自己过滤。
			continue
		}
		if err := v.Validate(ctx, req, content); err != nil {
			return err
		}
	}
	return nil
}
