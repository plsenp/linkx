package obs

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	appconfig "github.com/plsenp/linkx/internal/config"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

// OTLP/HTTP JSON 导出:字段编码必须符合协议(traceId 是 hex、时间是
// 十进制字符串、kind/status 用 OTLP 枚举)。用 httptest collector 当接收端,
// 把 body 反序列化回来逐项断言。
func TestOTLPExporterEncodes(t *testing.T) {
	var (
		mu     sync.Mutex
		bodies [][]byte
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			t.Errorf("path = %s, want /v1/traces", r.URL.Path)
		}
		if got := r.Header.Get("Content-Type"); got != "application/json" {
			t.Errorf("Content-Type = %q", got)
		}
		if got := r.Header.Get("X-Scope"); got != "test" {
			t.Errorf("自定义 header 未透传: %q", got)
		}
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, b)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	rt, err := Setup(context.Background(), Settings{
		Service:  "linkx-test",
		Instance: "i-1",
		Logs:     LogsConfig{Level: "error"},
		Traces: TracesConfig{
			Enabled: true, Endpoint: collector.URL, SampleRatio: 1,
			Timeout: appconfig.Duration(2 * time.Second),
			Headers: map[string]string{"X-Scope": "test"},
		},
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	_, span := rt.Tracer("test").Start(context.Background(), "do.thing")
	span.SetAttributes(attribute.String("conv", "g:1"), attribute.Int64("seq", 7), attribute.Bool("ok", true))
	span.SetStatus(codes.Error, "boom")
	span.End()

	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) == 0 {
		t.Fatal("collector 没收到导出请求")
	}
	var req otlpRequest
	if err := json.Unmarshal(bodies[0], &req); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if len(req.ResourceSpans) != 1 {
		t.Fatalf("resourceSpans = %d", len(req.ResourceSpans))
	}
	rs := req.ResourceSpans[0]
	if !hasKV(rs.Resource.Attributes, "service.name", "linkx-test") ||
		!hasKV(rs.Resource.Attributes, "service.instance.id", "i-1") {
		t.Fatalf("resource attrs = %+v", rs.Resource.Attributes)
	}
	if len(rs.ScopeSpans) != 1 || len(rs.ScopeSpans[0].Spans) != 1 {
		t.Fatalf("scopeSpans = %+v", rs.ScopeSpans)
	}
	got := rs.ScopeSpans[0].Spans[0]
	if got.Name != "do.thing" || got.TraceID == "" || got.SpanID == "" {
		t.Fatalf("span = %+v", got)
	}
	if len(got.TraceID) != 32 || len(got.SpanID) != 16 {
		t.Fatalf("id 不是 hex: trace=%q span=%q", got.TraceID, got.SpanID)
	}
	if got.StartTimeUnixNano == "" || got.EndTimeUnixNano == "" {
		t.Fatal("时间戳必须是非空十进制字符串")
	}
	if got.Status == nil || got.Status.Code != 2 || got.Status.Message != "boom" {
		t.Fatalf("status = %+v, want code=2(ERROR)", got.Status)
	}
	if !hasKV(got.Attributes, "conv", "g:1") {
		t.Fatalf("attrs = %+v", got.Attributes)
	}
	if v := findKV(got.Attributes, "seq"); v == nil || v.Value.IntValue == nil || *v.Value.IntValue != "7" {
		t.Fatalf("intValue 应编码为十进制字符串: %+v", v)
	}
}

// gRPC 两端拦截器:client span → server span 必须是同一条 trace,
// server 的 parent 是 client;RED 指标按 code/method 聚合。
func TestGRPCInterceptorsPropagateTrace(t *testing.T) {
	var (
		mu     sync.Mutex
		bodies [][]byte
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, b)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	rt, err := Setup(context.Background(), Settings{
		Service: "linkx-grpc-test",
		Logs:    LogsConfig{Level: "error"},
		Traces: TracesConfig{
			Enabled: true, Endpoint: collector.URL, SampleRatio: 1,
			Timeout: appconfig.Duration(2 * time.Second),
		},
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(rt.ServerOptions()...)
	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(gs, hs)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	conn, err := grpc.NewClient("passthrough:///bufnet", append(rt.DialOptions(),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return lis.DialContext(ctx)
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)...)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	ctx := context.Background()
	if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("health check: %v", err)
	}
	// 失败路径:未注册方法 → Unimplemented,span 与指标都要记成错误。
	if err := conn.Invoke(ctx, "/linkx.test.Unknown/Echo", &emptypb.Empty{}, &emptypb.Empty{}); err == nil {
		t.Fatal("未注册方法应返回错误")
	}

	body := scrapeMetrics(t, rt.Metrics())
	for _, want := range []string{
		`linkx_grpc_server_handled_total{`,
		`code="OK"`,
		`code="Unimplemented"`,
		`method="Check"`,
		`linkx_grpc_client_handled_total{`,
		`linkx_grpc_server_handling_seconds_bucket{`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics 缺 %q\n%s", want, body)
		}
	}

	if err := rt.Close(context.Background()); err != nil {
		t.Fatalf("close: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()

	var spans []otlpSpan
	for _, b := range bodies {
		var req otlpRequest
		if err := json.Unmarshal(b, &req); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		for _, rs := range req.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				spans = append(spans, ss.Spans...)
			}
		}
	}
	// 只取 Check 这一对:同一批里还有失败调用(Unimplemented)的 span。
	const method = "/grpc.health.v1.Health/Check"
	var client, server *otlpSpan
	for i := range spans {
		if spans[i].Name != method {
			continue
		}
		switch spans[i].Kind {
		case 3: // OTLP client
			client = &spans[i]
		case 2: // OTLP server
			server = &spans[i]
		}
	}
	if client == nil || server == nil {
		t.Fatalf("缺 client/server span: %+v", spans)
	}
	if client.TraceID != server.TraceID {
		t.Fatalf("trace 没串起来: client=%s server=%s", client.TraceID, server.TraceID)
	}
	if server.ParentSpanID != client.SpanID {
		t.Fatalf("server.parent = %s, want client.span = %s", server.ParentSpanID, client.SpanID)
	}
	if server.Status == nil || server.Status.Code != 1 { // OK
		t.Fatalf("server span status = %+v", server.Status)
	}
}

// traceparent 往返:提取后在消费端开的 span 与生产端共享 trace id。
func TestTraceparentRoundTrip(t *testing.T) {
	// 这个用例只关心 W3C 头往返,直接用本地 provider(不启 exporter):
	// 用 Setup 会因「未配 traces」而装 no-op provider,反而没有 span。
	provider := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(provider)
	defer func() { _ = provider.Shutdown(context.Background()) }()

	ctx, span := provider.Tracer("test").Start(context.Background(), "producer")
	defer span.End()
	traceparent := Traceparent(ctx)
	if traceparent == "" {
		t.Fatal("有效 span 应能导出 traceparent")
	}

	cctx, cspan := StartConsumerSpan(WithTraceparent(context.Background(), traceparent), "consumer")
	defer cspan.End()
	if got, want := TraceID(cctx), span.SpanContext().TraceID().String(); got != want {
		t.Fatalf("consumer trace = %s, want %s", got, want)
	}
	if Traceparent(context.Background()) != "" {
		t.Fatal("无 span 时不应产生 traceparent")
	}
}

func scrapeMetrics(t *testing.T, m *Metrics) string {
	t.Helper()
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("metrics status = %d", rec.Code)
	}
	return rec.Body.String()
}

func findKV(kvs []otlpKeyValue, key string) *otlpKeyValue {
	for i := range kvs {
		if kvs[i].Key == key {
			return &kvs[i]
		}
	}
	return nil
}

func hasKV(kvs []otlpKeyValue, key, want string) bool {
	kv := findKV(kvs, key)
	return kv != nil && kv.Value.StringValue != nil && *kv.Value.StringValue == want
}
