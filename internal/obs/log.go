package obs

import (
	"context"
	"io"
	"log/slog"
	"os"

	appconfig "github.com/plsenp/linkx/internal/config"
	"go.opentelemetry.io/otel/trace"
)

// 日志里的 trace 关联字段名。用 snake_case 是为了和 Prometheus 标签、
// 常见采集端(grep/json 解析)一致。
const (
	AttrTraceID = "trace_id"
	AttrSpanID  = "span_id"

	// TraceHeader 是 W3C Trace Context 的 header 名,跨 gRPC metadata、
	// Kafka record header、NATS header 都用同一个 key。
	TraceHeader = "traceparent"
)

type ctxKey struct{}

// NewLogger 按配置建 logger。text 面向本地阅读,json 面向采集端。
//
// 默认写 stderr:stdout 留给业务输出(如果有),这样 `./bin/core > log` 与
// `2> log` 都符合习惯。
func NewLogger(c LogsConfig) *slog.Logger { return newLogger(c, os.Stderr) }

// newLogger 是 NewLogger 的可注入版本:测试用 bytes.Buffer 捕获输出。
func newLogger(c LogsConfig, w io.Writer) *slog.Logger {
	opts := &slog.HandlerOptions{Level: appconfig.ParseLevel(c.Level)}
	var h slog.Handler
	if c.Format == "json" {
		h = slog.NewJSONHandler(w, opts)
	} else {
		h = slog.NewTextHandler(w, opts)
	}
	// 外层 handler 从 ctx 里取 trace 上下文,这样任何 `log.InfoContext(ctx, …)`
	// 都会自动带上 trace_id/span_id,业务代码不用手写 attrs。
	return slog.New(&traceContextHandler{next: h})
}

// traceContextHandler 在日志记录里补 trace_id / span_id。
//
// 字段已存在时不重复加:`obs.From(ctx)` 返回的 logger 已经把这两个字段
// 挂在 WithAttrs 上,再走 Handle 的注入就会重复。
type traceContextHandler struct {
	next slog.Handler
}

func (h *traceContextHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return h.next.Enabled(ctx, l)
}

func (h *traceContextHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() && !hasAttr(r, AttrTraceID) {
		r.AddAttrs(
			slog.String(AttrTraceID, sc.TraceID().String()),
			slog.String(AttrSpanID, sc.SpanID().String()),
		)
	}
	return h.next.Handle(ctx, r)
}

func (h *traceContextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &traceContextHandler{next: h.next.WithAttrs(attrs)}
}

func (h *traceContextHandler) WithGroup(name string) slog.Handler {
	return &traceContextHandler{next: h.next.WithGroup(name)}
}

func hasAttr(r slog.Record, key string) bool {
	found := false
	r.Attrs(func(a slog.Attr) bool {
		if a.Key == key {
			found = true
			return false
		}
		return true
	})
	return found
}

// WithLogger 把 logger 放进 ctx,供下游 `From(ctx)` 取用。
// gRPC 拦截器用它把进程 logger 交给 handler。
func WithLogger(ctx context.Context, l *slog.Logger) context.Context {
	if l == nil {
		return ctx
	}
	return context.WithValue(ctx, ctxKey{}, l)
}

// From 返回与 ctx 关联的 logger,并预先挂上 trace_id/span_id。
//
// 业务代码里推荐的写法:
//
//	log := obs.From(ctx)          // 进程 logger + trace 字段
//	log.Info("send ok", "seq", seq)
//
// 用 `log.InfoContext(ctx, …)` 也可以(handler 会从 ctx 补字段),但 From
// 的写法不要求每一处都记得传 ctx。
func From(ctx context.Context) *slog.Logger {
	l := slog.Default()
	if v, ok := ctx.Value(ctxKey{}).(*slog.Logger); ok && v != nil {
		l = v
	}
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		l = l.With(
			slog.String(AttrTraceID, sc.TraceID().String()),
			slog.String(AttrSpanID, sc.SpanID().String()),
		)
	}
	return l
}

// TraceID 返回 ctx 里有效 span 的 trace id(无则空串)。测试、日志标签用。
func TraceID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		return sc.TraceID().String()
	}
	return ""
}

// SpanID 返回 ctx 里有效 span 的 span id(无则空串)。
func SpanID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		return sc.SpanID().String()
	}
	return ""
}
