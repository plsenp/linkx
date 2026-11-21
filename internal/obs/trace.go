package obs

import (
	"context"
	"runtime/debug"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// TracerName 是内部 span 的 instrumentation scope 名。
const TracerName = "github.com/plsenp/linkx"

// newTracerProvider 按配置建 provider;未启用返回 (nil, nil) —— 调用方把
// nil 当作「no-op 追踪」处理,业务代码不用到处判空。
func newTracerProvider(ctx context.Context, s Settings) (*sdktrace.TracerProvider, error) {
	if !s.TracesOn() {
		// 显式装 no-op provider:不依赖「进程里没有别的库设置过全局 provider」。
		otel.SetTracerProvider(noop.NewTracerProvider())
		return nil, nil
	}
	exp, err := newOTLPHTTPExporter(s.Traces)
	if err != nil {
		return nil, err
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(buildResource(ctx, s)),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(s.Traces.SampleRatio))),
	)
	otel.SetTracerProvider(tp)
	return tp, nil
}

// buildResource 描述「这是谁」:指标和日志里的进程身份最终都来自这里,
// 三者对齐才能在一个面板里按 service 下钻。
func buildResource(_ context.Context, s Settings) *resource.Resource {
	attrs := []attribute.KeyValue{
		attribute.String("service.name", s.Service),
		attribute.String("service.version", buildVersion()),
	}
	if s.Instance != "" {
		attrs = append(attrs, attribute.String("service.instance.id", s.Instance))
	}
	return resource.NewWithAttributes("", attrs...)
}

// buildVersion 取构建版本:优先 vcs.revision(短 sha),其次模块版本,
// 都没有就是 devel。容器镜像里通常只有 sha 可用。
func buildVersion() string {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return "devel"
	}
	for _, s := range bi.Settings {
		if s.Key == "vcs.revision" && len(s.Value) >= 7 {
			return s.Value[:7]
		}
	}
	if bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "devel"
}

func tracerFor(tp *sdktrace.TracerProvider, name ...string) trace.Tracer {
	n := TracerName
	if len(name) > 0 && name[0] != "" {
		n = name[0]
	}
	if tp == nil {
		// 未启用追踪时用全局 provider(通常也是 no-op):调用方可以不判空。
		return otel.Tracer(n)
	}
	return tp.Tracer(n)
}

// StartSpan 在进程 tracer 上开一个内部 span。追踪未启用时是 no-op,
// 业务代码可以无条件调用(返回值仍是合法的 span 对象)。
func StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer(TracerName).Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(attrs...))
}

// StartConsumerSpan 为「从队列里取出并处理一条记录」开消费端 span。
// 父级由调用方先从消息头里 Extract 出来(见 WithTraceparent),
// 这样异步链路(ingress → raw → sequencer → kafka-seq → store/pusher)
// 才是一条 trace,而不是互相独立的 N 条。
func StartConsumerSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer(TracerName).Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(attrs...))
}

// StartProducerSpan 为「把一条记录写进队列」开生产端 span。
func StartProducerSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	return otel.Tracer(TracerName).Start(ctx, name,
		trace.WithSpanKind(trace.SpanKindProducer),
		trace.WithAttributes(attrs...))
}

// SetSpanError 把错误记到 span 上。gRPC 状态码由拦截器单独设置,
// 这里只处理业务错误。
func SetSpanError(span trace.Span, err error) {
	if err == nil || span == nil {
		return
	}
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
}

// SetSpanOK 显式把 span 标成功。默认 UNSET 在多数后端也能显示,
// 但显式 OK 能让「失败率」面板不必猜 UNSET 的含义。
func SetSpanOK(span trace.Span) {
	if span != nil {
		span.SetStatus(codes.Ok, "")
	}
}
