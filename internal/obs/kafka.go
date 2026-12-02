package obs

import (
	"context"

	"go.opentelemetry.io/otel"
)

// KafkaHeaderCarrier 是 Kafka 记录头的 trace 传播载体。
//
// 它用 map 而不是 kgo.RecordHeader:obs 是通用可观测性层,不能为了
// 传播一个 traceparent 让 media 这种不碰 Kafka 的进程也链入 kgo。
// 异步边界(produce/consume)上的 map 分配可以忽略。
type KafkaHeaderCarrier map[string]string

func (c KafkaHeaderCarrier) Get(key string) string { return c[key] }

func (c KafkaHeaderCarrier) Set(key, value string) { c[key] = value }

func (c KafkaHeaderCarrier) Keys() []string {
	out := make([]string, 0, len(c))
	for k := range c {
		out = append(out, k)
	}
	return out
}

// InjectKafka 把当前 trace context 注入一个新的 carrier。
//
// 没有活跃 span 时返回空 carrier(调用方据此不写 header)——不要凭空
// 造一个 traceparent。
func InjectKafka(ctx context.Context) KafkaHeaderCarrier {
	c := KafkaHeaderCarrier{}
	// 全局 propagator 在 Setup 里设过;没有活跃 span 时它不写任何 key,
	// 下面的 len 检查让调用方不写空 header。
	otel.GetTextMapPropagator().Inject(ctx, c)
	if len(c) == 0 {
		return nil
	}
	return c
}

// ExtractKafka 从 carrier 恢复 trace context。
//
// 恢复出来的 ctx 已带 remote span(链接到生产端),store/pusher/sequencer
// 用它开子 span 或打日志,整条异步链路就串起来了。
func ExtractKafka(ctx context.Context, c KafkaHeaderCarrier) context.Context {
	if len(c) == 0 {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, c)
}
