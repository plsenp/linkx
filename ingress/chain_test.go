package ingress

import (
	"context"
	"errors"
	"testing"

	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// orderValidator 记录自己被调用,用来断言链的执行顺序。
type orderValidator struct {
	name  string
	trace *[]string
	err   error
}

func (v *orderValidator) Validate(context.Context, *ingressv1.SendRequest, *msgv1.Content) error {
	*v.trace = append(*v.trace, v.name)
	return v.err
}

// 链的顺序有语义:先判「能不能发」,再判「内容合不合规」。
// 反过来的话,一个不在群里的人发超长文本会先收到「文本太长」。
func TestChainRunsInOrder(t *testing.T) {
	var trace []string
	c := Chain{
		&orderValidator{name: "a", trace: &trace},
		&orderValidator{name: "b", trace: &trace},
		&orderValidator{name: "c", trace: &trace},
	}
	if err := c.Validate(context.Background(), nil, nil); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if len(trace) != 3 || trace[0] != "a" || trace[1] != "b" || trace[2] != "c" {
		t.Fatalf("调用顺序 = %v, want [a b c]", trace)
	}
}

// 首个 BusiRejection 短路,后面的不执行。
//
// 不短路的话,链尾那个要查 PG 的校验器会在每条被拒的消息上白查一次 ——
// 而被拒的消息恰恰是攻击者最容易大量制造的。
func TestChainShortCircuits(t *testing.T) {
	var trace []string
	c := Chain{
		&orderValidator{name: "a", trace: &trace},
		&orderValidator{name: "b", trace: &trace, err: &BusiRejection{Code: 5, Msg: "no"}},
		&orderValidator{name: "c", trace: &trace},
	}
	err := c.Validate(context.Background(), nil, nil)
	if err == nil {
		t.Fatal("期望被拒")
	}
	if len(trace) != 2 {
		t.Fatalf("调用顺序 = %v,短路之后不该执行 c", trace)
	}
}

// 非业务拒绝的错误(查库失败)同样短路,但必须原样上抛 ——
// Service 靠它区分「可重试」与「不要重试」。
func TestChainPropagatesSystemError(t *testing.T) {
	var trace []string
	boom := errors.New("pg down")
	c := Chain{
		&orderValidator{name: "a", trace: &trace, err: boom},
		&orderValidator{name: "b", trace: &trace},
	}
	err := c.Validate(context.Background(), nil, nil)
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want %v", err, boom)
	}
	if len(trace) != 1 {
		t.Fatalf("调用顺序 = %v", trace)
	}
}

// nil 槽被跳过,而不是 panic。装配时按开关塞 nil 比让调用方自己过滤更省事。
func TestChainSkipsNil(t *testing.T) {
	var trace []string
	c := Chain{nil, &orderValidator{name: "a", trace: &trace}, nil}
	if err := c.Validate(context.Background(), nil, nil); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if len(trace) != 1 {
		t.Fatalf("调用顺序 = %v", trace)
	}
}

// 空链放行。它表示「没有配置任何校验」,与 validation 开关关闭等价。
func TestEmptyChainAllows(t *testing.T) {
	if err := (Chain{}).Validate(context.Background(), nil, nil); err != nil {
		t.Fatalf("空链应当放行: %v", err)
	}
}
