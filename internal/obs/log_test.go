package obs

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// NewLogger 的两个路径都要能把 trace_id 写进日志:
//  1. InfoContext(ctx, …):handler 从 ctx 取 span;
//  2. obs.From(ctx).Info(…):logger 预先挂 attrs(业务代码更常见的写法)。
func TestLoggerTraceCorrelation(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger(LogsConfig{Level: "debug", Format: "text"}, &buf)
	slog.SetDefault(log)

	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	ctx, span := tp.Tracer("test").Start(context.Background(), "op")
	defer span.End()
	wantTrace := span.SpanContext().TraceID().String()
	wantSpan := span.SpanContext().SpanID().String()

	// 路径 1:InfoContext + handler 注入。
	log.InfoContext(ctx, "via context")
	out := buf.String()
	if !strings.Contains(out, AttrTraceID+"="+wantTrace) {
		t.Fatalf("InfoContext 日志缺 trace_id:\n%s", out)
	}
	if !strings.Contains(out, AttrSpanID+"="+wantSpan) {
		t.Fatalf("InfoContext 日志缺 span_id:\n%s", out)
	}

	// 路径 2:From(ctx) + 预挂 attrs(不会重复注入)。
	buf.Reset()
	ctx2 := WithLogger(ctx, log)
	From(ctx2).Info("via from")
	out = buf.String()
	if got := strings.Count(out, AttrTraceID+"="); got != 1 {
		t.Fatalf("trace_id 出现 %d 次,应在 From 里挂一次:\n%s", got, out)
	}
	if !strings.Contains(out, wantTrace) {
		t.Fatalf("From 日志缺 trace_id:\n%s", out)
	}
}

// 没有 span 时不能凭空造字段;非 debug 级别要能被 Level 过滤。
func TestLoggerNoTraceAndLevel(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger(LogsConfig{Level: "warn"}, &buf)
	log.Info("hidden")
	if buf.Len() != 0 {
		t.Fatalf("info 应被 warn 级别过滤,得到: %s", buf.String())
	}
	log.Warn("visible")
	if strings.Contains(buf.String(), AttrTraceID) {
		t.Fatalf("无 span 时不应有 trace_id: %s", buf.String())
	}
}

// JSON 格式用于采集端;字段名保持 snake_case(trace_id/span_id)。
func TestLoggerJSONFormat(t *testing.T) {
	var buf bytes.Buffer
	log := newLogger(LogsConfig{Level: "info", Format: "json"}, &buf)
	tp := sdktrace.NewTracerProvider()
	defer func() { _ = tp.Shutdown(context.Background()) }()
	ctx, span := tp.Tracer("test").Start(context.Background(), "op")
	defer span.End()

	log.InfoContext(ctx, "hello", "k", "v")
	out := buf.String()
	if !strings.HasPrefix(out, "{") {
		t.Fatalf("json 格式应以 { 开头:\n%s", out)
	}
	if !strings.Contains(out, `"trace_id":"`+span.SpanContext().TraceID().String()+`"`) {
		t.Fatalf("json 日志缺 trace_id:\n%s", out)
	}
}

// Span 辅助函数在禁用追踪时也必须可调用(no-op)。
func TestSpanHelpersNoopWhenDisabled(t *testing.T) {
	otel.SetTracerProvider(noop.NewTracerProvider())
	ctx, span := StartSpan(context.Background(), "noop", attribute.String("k", "v"))
	if span == nil {
		t.Fatal("StartSpan 不应返回 nil")
	}
	SetSpanError(span, io.ErrUnexpectedEOF)
	SetSpanOK(span)
	span.End()
	if TraceID(ctx) != "" {
		t.Fatalf("未采样/未启用时 TraceID = %q, want empty", TraceID(ctx))
	}
}
