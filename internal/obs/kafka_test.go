package obs

import (
	"context"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// TestKafkaTracePropagation 验证 OB-01 的异步传播载体:produce 端注入、
// consume 端恢复后拿到同一个 trace id。
func TestKafkaTracePropagation(t *testing.T) {
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })

	ctx, span := tp.Tracer("test").Start(context.Background(), "produce")
	defer span.End()

	carrier := InjectKafka(ctx)
	if len(carrier) == 0 {
		t.Fatal("有活跃 span 时必须写出 traceparent")
	}
	if carrier["traceparent"] == "" {
		t.Fatalf("carrier = %v, want traceparent", carrier)
	}

	got := ExtractKafka(context.Background(), carrier)
	want := trace.SpanContextFromContext(ctx).TraceID()
	if sc := trace.SpanContextFromContext(got); sc.TraceID() != want {
		t.Fatalf("restored trace id = %s, want %s", sc.TraceID(), want)
	}
}

// TestKafkaTracePropagationNoSpan 验证没有活跃 span 时不凭空写 header。
func TestKafkaTracePropagationNoSpan(t *testing.T) {
	otel.SetTracerProvider(sdktrace.NewTracerProvider())
	otel.SetTextMapPropagator(propagation.TraceContext{})
	if got := InjectKafka(context.Background()); got != nil {
		t.Fatalf("无 span 时不应注入, got %v", got)
	}
	if got := ExtractKafka(context.Background(), nil); got == nil {
		t.Fatal("空 carrier 应原样返回 ctx")
	}
}
