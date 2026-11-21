package obs

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Traceparent 返回当前 span 的 W3C traceparent 值;没有有效 span 时返回空串。
//
// 跨异步队列(Kafka raw / kafka-seq / NATS)的 trace 传播靠它:生产端把
// 这个字符串写进消息头,消费端用 WithTraceparent 还原成父上下文,再开
// consumer span。没有它,ingress → sequencer → store/pusher 会变成 N 条
// 互不相关的 trace —— 而这恰恰是排查「消息为什么慢/丢了」时最需要的链路。
func Traceparent(ctx context.Context) string {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return ""
	}
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get(TraceHeader)
}

// WithTraceparent 把消息头里的 traceparent 还原成远端父上下文。
// 空值/非法值都返回原 ctx(不报错:追踪不该让消息处理失败)。
func WithTraceparent(ctx context.Context, traceparent string) context.Context {
	if traceparent == "" {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier{TraceHeader: traceparent})
}
