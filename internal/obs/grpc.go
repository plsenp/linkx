package obs

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	gcodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// metadataCarrier 让 W3C propagator 能读写 gRPC metadata。
type metadataCarrier struct{ md metadata.MD }

func (c metadataCarrier) Get(key string) string {
	vs := c.md.Get(key)
	if len(vs) == 0 {
		return ""
	}
	return vs[len(vs)-1]
}

func (c metadataCarrier) Set(key, value string) { c.md.Set(key, value) }

func (c metadataCarrier) Keys() []string {
	out := make([]string, 0, len(c.md))
	for k := range c.md {
		out = append(out, k)
	}
	return out
}

// splitFullMethod 把 "/linkx.ingress.v1.IngressService/Send" 拆成
// ("linkx.ingress.v1.IngressService", "Send")。
func splitFullMethod(full string) (service, method string) {
	full = strings.TrimPrefix(full, "/")
	if i := strings.LastIndexByte(full, '/'); i >= 0 {
		return full[:i], full[i+1:]
	}
	return full, ""
}

// unaryServerInterceptor 是服务端统一入口:提取 trace 上下文、开 span、
// 记 RED 指标、给 ctx 挂 logger、失败时打带 trace_id 的日志。
//
// 拦截器只做「传输层」的事,不碰业务语义 —— 业务指标(seq 分配量、outbox
// 积压)由各子系统自己注册,否则这个包会认识所有领域。
func (r *Runtime) unaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		service, method := splitFullMethod(info.FullMethod)

		// 上游若带了 traceparent,从这里开始就是它的子 span;没带则开新 trace。
		if md, ok := metadata.FromIncomingContext(ctx); ok && len(md) > 0 {
			ctx = r.prop.Extract(ctx, metadataCarrier{md: md})
		}
		ctx = WithLogger(ctx, r.log)

		ctx, span := r.tracer.Start(ctx, info.FullMethod,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", service),
				attribute.String("rpc.method", method),
			))
		defer span.End()

		r.metrics.serverStart(service, method)
		start := time.Now()
		resp, err := handler(ctx, req)

		code := status.Code(err)
		r.metrics.serverEnd(service, method, code.String(), time.Since(start))
		span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, code.String())
			// Canceled 是客户端主动断开(例如翻历史时取消),不是服务端故障;
			// 打 Warn 会把正常行为刷成告警。
			//
			// 其余失败按 2 的幂采样:下游宕机时每个请求都会失败,逐条 Warn
			// 会形成日志洪峰,把真正有用的信号淹掉。前 1000 条全打(摸索期
			// 需要细节),之后只在 1/2/4/8… 次打一条,总数仍在指标里。
			if code != gcodes.Canceled {
				n := r.grpcFailed.Add(1)
				if n <= 1000 || n&(n-1) == 0 {
					r.log.WarnContext(ctx, "grpc failed",
						"method", info.FullMethod, "code", code.String(),
						"duration_ms", time.Since(start).Milliseconds(),
						"total_failed", n, "err", err)
				}
			}
		} else {
			span.SetStatus(codes.Ok, "")
		}
		return resp, err
	}
}

// unaryClientInterceptor 是客户端统一入口:开 client span、把 traceparent
// 写进 metadata、记客户端指标。
//
// 顺序很重要:先 Start(拿到新 span 的 ctx)再 Inject,否则下游收到的
// 还是父 span 的 id,链路会缺一层。
func (r *Runtime) unaryClientInterceptor() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any,
		cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		service, name := splitFullMethod(method)

		ctx, span := r.tracer.Start(ctx, method,
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(
				attribute.String("rpc.system", "grpc"),
				attribute.String("rpc.service", service),
				attribute.String("rpc.method", name),
			))
		defer span.End()

		md, _ := metadata.FromOutgoingContext(ctx)
		md = md.Copy()
		if md == nil {
			md = metadata.MD{}
		}
		r.prop.Inject(ctx, metadataCarrier{md: md})
		ctx = metadata.NewOutgoingContext(ctx, md)

		r.metrics.clientStart(service, name)
		start := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)

		code := status.Code(err)
		r.metrics.clientEnd(service, name, code.String(), time.Since(start))
		span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(code)))
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, code.String())
		} else {
			span.SetStatus(codes.Ok, "")
		}
		return err
	}
}
