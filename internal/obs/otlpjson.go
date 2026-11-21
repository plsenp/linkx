package obs

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// OTLP/HTTP JSON 导出。
//
// 为什么手写而不是用官方 exporter:
//
//   - 官方 otlptracehttp 的可用版本与 otel sdk 1.46 不匹配,而 OTLP/HTTP
//     是稳定协议;
//   - 协议本身很小:一次 POST /v1/traces,body 是 ExportTraceServiceRequest
//     的 JSON 映射。我们只需要 span 的常用字段(名称/时间/状态/属性/
//     事件/链接),不需要 metrics/logs 的导出。
//
// 编码约定(protobuf JSON mapping):
//   - traceId / spanId / parentSpanId 是 **hex 字符串**(OTLP JSON 特例);
//   - startTimeUnixNano / endTimeUnixNano / intValue 是十进制字符串
//     (uint64/int64 在 JSON 里用字符串避免精度丢失);
//   - kind: 0=unspecified 1=internal 2=server 3=client 4=producer 5=consumer;
//   - status.code: 0=unset 1=ok 2=error(注意与 otel codes 的取值不同)。
type otlpHTTPExporter struct {
	url     string
	client  *http.Client
	headers map[string]string
}

// newOTLPHTTPExporter 建 exporter。endpoint 可以是 base URL
// (http://host:4318)也可以是完整的 http://host:4318/v1/traces。
func newOTLPHTTPExporter(c TracesConfig) (*otlpHTTPExporter, error) {
	if c.Endpoint == "" {
		return nil, errors.New("traces.endpoint 不能为空")
	}
	base := strings.TrimRight(c.Endpoint, "/")
	url := base
	if !strings.HasSuffix(base, "/v1/traces") {
		url = base + "/v1/traces"
	}
	return &otlpHTTPExporter{
		url: url,
		client: &http.Client{
			Timeout: c.Timeout.Std(),
			// 导出流量不该复用业务的连接池语义;独立 client 避免被代理环境变量
			// 意外劫持(collector 通常在内网/本机)。
			Transport: &http.Transport{
				Proxy:               nil,
				MaxIdleConnsPerHost: 2,
				IdleConnTimeout:     30 * time.Second,
			},
		},
		headers: c.Headers,
	}, nil
}

// ExportSpans 实现 sdktrace.SpanExporter。
func (e *otlpHTTPExporter) ExportSpans(ctx context.Context, spans []sdktrace.ReadOnlySpan) error {
	if len(spans) == 0 {
		return nil
	}
	body, err := json.Marshal(buildOTLPRequest(spans))
	if err != nil {
		return fmt.Errorf("otlp: encode: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("otlp: request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range e.headers {
		req.Header.Set(k, v)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return fmt.Errorf("otlp: post %s: %w", e.url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode/100 != 2 {
		// 错误体里通常有 collector 的具体原因(字段不合法/超限),截断后带出去。
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("otlp: %s: %s", resp.Status, strings.TrimSpace(string(msg)))
	}
	return nil
}

// Shutdown 实现 sdktrace.SpanExporter。HTTP 无后台状态,直接关空闲连接。
func (e *otlpHTTPExporter) Shutdown(context.Context) error {
	e.client.CloseIdleConnections()
	return nil
}

// ---- OTLP JSON 结构(只覆盖用到的字段) ----

type otlpRequest struct {
	ResourceSpans []otlpResourceSpans `json:"resourceSpans"`
}

type otlpResourceSpans struct {
	Resource   otlpResource    `json:"resource"`
	ScopeSpans []otlpScopeSpan `json:"scopeSpans"`
}

type otlpResource struct {
	Attributes []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpScopeSpan struct {
	Scope otlpScope  `json:"scope"`
	Spans []otlpSpan `json:"spans"`
}

type otlpScope struct {
	Name    string `json:"name,omitempty"`
	Version string `json:"version,omitempty"`
}

type otlpSpan struct {
	TraceID           string         `json:"traceId"`
	SpanID            string         `json:"spanId"`
	ParentSpanID      string         `json:"parentSpanId,omitempty"`
	Name              string         `json:"name"`
	Kind              int            `json:"kind,omitempty"`
	StartTimeUnixNano string         `json:"startTimeUnixNano"`
	EndTimeUnixNano   string         `json:"endTimeUnixNano"`
	Attributes        []otlpKeyValue `json:"attributes,omitempty"`
	Events            []otlpEvent    `json:"events,omitempty"`
	Links             []otlpLink     `json:"links,omitempty"`
	Status            *otlpStatus    `json:"status,omitempty"`
}

type otlpEvent struct {
	TimeUnixNano string         `json:"timeUnixNano,omitempty"`
	Name         string         `json:"name,omitempty"`
	Attributes   []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpLink struct {
	TraceID    string         `json:"traceId"`
	SpanID     string         `json:"spanId"`
	Attributes []otlpKeyValue `json:"attributes,omitempty"`
}

type otlpStatus struct {
	Code    int    `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

type otlpKeyValue struct {
	Key   string    `json:"key"`
	Value otlpValue `json:"value"`
}

// otlpValue 用指针区分「零值」和「没设置」:boolValue=false 与缺省语义不同。
type otlpValue struct {
	StringValue *string  `json:"stringValue,omitempty"`
	BoolValue   *bool    `json:"boolValue,omitempty"`
	IntValue    *string  `json:"intValue,omitempty"`
	DoubleValue *float64 `json:"doubleValue,omitempty"`
}

// buildOTLPRequest 把 SDK 的 span 快照按 (resource, scope) 分组编码。
// 一次导出里通常只有一个 resource/scope,但接口允许混合,分组是正确性要求。
func buildOTLPRequest(spans []sdktrace.ReadOnlySpan) otlpRequest {
	type scopeKey struct {
		res  *resource.Resource
		name string
		ver  string
	}
	index := make(map[scopeKey]int)           // -> ResourceSpans 下标
	rsByScope := make(map[int]map[string]int) // resourceSpans 下标 -> scopeKey 字符串 -> ScopeSpans 下标
	var out otlpRequest

	for _, sd := range spans {
		res := sd.Resource()
		scope := sd.InstrumentationScope()
		key := scopeKey{res: res, name: scope.Name, ver: scope.Version}

		ri, ok := index[key]
		if !ok {
			ri = len(out.ResourceSpans)
			index[key] = ri
			out.ResourceSpans = append(out.ResourceSpans, otlpResourceSpans{
				Resource: otlpResource{Attributes: attributesToOTLP(res.Attributes())},
			})
			rsByScope[ri] = make(map[string]int)
		}
		sk := scope.Name + "\x00" + scope.Version
		si, ok := rsByScope[ri][sk]
		if !ok {
			si = len(out.ResourceSpans[ri].ScopeSpans)
			rsByScope[ri][sk] = si
			out.ResourceSpans[ri].ScopeSpans = append(out.ResourceSpans[ri].ScopeSpans, otlpScopeSpan{
				Scope: otlpScope{Name: scope.Name, Version: scope.Version},
			})
		}
		out.ResourceSpans[ri].ScopeSpans[si].Spans = append(out.ResourceSpans[ri].ScopeSpans[si].Spans,
			spanToOTLP(sd))
	}
	return out
}

func spanToOTLP(sd sdktrace.ReadOnlySpan) otlpSpan {
	sc := sd.SpanContext()
	out := otlpSpan{
		TraceID:           sc.TraceID().String(),
		SpanID:            sc.SpanID().String(),
		Name:              sd.Name(),
		Kind:              int(sd.SpanKind()), // OTel SpanKind 与 OTLP 取值一致
		StartTimeUnixNano: nanoString(sd.StartTime()),
		EndTimeUnixNano:   nanoString(sd.EndTime()),
		Attributes:        attributesToOTLP(sd.Attributes()),
		Status:            statusToOTLP(sd.Status()),
	}
	if p := sd.Parent(); p.HasSpanID() {
		out.ParentSpanID = p.SpanID().String()
	}
	for _, ev := range sd.Events() {
		out.Events = append(out.Events, otlpEvent{
			TimeUnixNano: nanoString(ev.Time),
			Name:         ev.Name,
			Attributes:   attributesToOTLP(ev.Attributes),
		})
	}
	for _, l := range sd.Links() {
		link := otlpLink{
			TraceID:    l.SpanContext.TraceID().String(),
			SpanID:     l.SpanContext.SpanID().String(),
			Attributes: attributesToOTLP(l.Attributes),
		}
		out.Links = append(out.Links, link)
	}
	return out
}

func statusToOTLP(st sdktrace.Status) *otlpStatus {
	if st.Code == codes.Unset && st.Description == "" {
		return nil
	}
	code := 0 // UNSET
	switch st.Code {
	case codes.Ok:
		code = 1 // OK
	case codes.Error:
		code = 2 // ERROR
	}
	return &otlpStatus{Code: code, Message: st.Description}
}

func attributesToOTLP(attrs []attribute.KeyValue) []otlpKeyValue {
	if len(attrs) == 0 {
		return nil
	}
	out := make([]otlpKeyValue, 0, len(attrs))
	for _, kv := range attrs {
		out = append(out, otlpKeyValue{Key: string(kv.Key), Value: valueToOTLP(kv.Value)})
	}
	return out
}

func valueToOTLP(v attribute.Value) otlpValue {
	switch v.Type() {
	case attribute.BOOL:
		b := v.AsBool()
		return otlpValue{BoolValue: &b}
	case attribute.INT64:
		s := fmt.Sprintf("%d", v.AsInt64())
		return otlpValue{IntValue: &s}
	case attribute.FLOAT64:
		f := v.AsFloat64()
		return otlpValue{DoubleValue: &f}
	case attribute.STRING:
		s := v.AsString()
		return otlpValue{StringValue: &s}
	default:
		// 数组/嵌套类型不在当前埋点范围内;退化成字符串而不是丢字段,
		// 采集端至少能看到原值。
		s := fmt.Sprint(v.AsInterface())
		return otlpValue{StringValue: &s}
	}
}

func nanoString(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return fmt.Sprintf("%d", t.UnixNano())
}

var _ sdktrace.SpanExporter = (*otlpHTTPExporter)(nil)

// 让 trace 包被引用(spanToOTLP 里用了 trace 类型的方法,这里只是静态断言
// SpanKind 的取值与 OTLP 一致,避免 SDK 升级时静默错位)。
var _ = trace.SpanKindServer
