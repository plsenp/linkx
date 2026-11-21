package obs

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestSettingsDefaults(t *testing.T) {
	var s Settings
	s.SetDefaults("linkx-core")
	if s.Service != "linkx-core" || s.Logs.Level != "info" || s.Logs.Format != "text" {
		t.Fatalf("defaults = %+v", s)
	}
	if s.Traces.SampleRatio != 0.1 || s.Traces.Timeout.Std() != 3*time.Second {
		t.Fatalf("traces defaults = %+v", s.Traces)
	}
	if s.MetricsOn() || s.TracesOn() {
		t.Fatal("空配置不应开启 metrics/traces")
	}
}

func TestSettingsTracesAndMetricsOn(t *testing.T) {
	s := Settings{
		Logs:    LogsConfig{Level: "warn", Format: "json"},
		Metrics: MetricsConfig{Listen: "127.0.0.1:0"},
		Traces:  TracesConfig{Enabled: true, Endpoint: "http://collector:4318", SampleRatio: 2},
	}
	s.SetDefaults("svc")
	if !s.MetricsOn() {
		t.Fatal("metrics 应开启")
	}
	if !s.TracesOn() {
		t.Fatal("traces 应开启")
	}
	if s.Traces.SampleRatio != 1 {
		t.Fatalf("sample_ratio 应被夹到 1,得到 %v", s.Traces.SampleRatio)
	}
	// 只开 enabled 不配 endpoint 时视为关闭(避免误以为在导出)。
	s.Traces.Endpoint = ""
	if s.TracesOn() {
		t.Fatal("没有 endpoint 时不应视为开启")
	}
}

// Setup 预绑定端口:地址非法时启动期就报错,而不是等第一个 scrape 才失败。
func TestSetupRejectsBadListen(t *testing.T) {
	_, err := Setup(context.Background(), Settings{
		Logs:    LogsConfig{Level: "error"},
		Metrics: MetricsConfig{Listen: "256.256.256.256:not-a-port"},
	})
	if err == nil {
		t.Fatal("非法 metrics.listen 应报错")
	}
}

// 配置了 metrics.listen 后:ServeHTTP 能出 /metrics,Close 幂等。
func TestSetupServersMetricsHTTP(t *testing.T) {
	rt, err := Setup(context.Background(), Settings{
		Logs:    LogsConfig{Level: "error"},
		Metrics: MetricsConfig{Listen: "127.0.0.1:0"},
	})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	if !rt.HasHTTP() {
		t.Fatal("应配置了 HTTP 端口")
	}
	errCh := make(chan error, 1)
	go func() { errCh <- rt.ServeHTTP() }()

	addr := rt.listener.Addr().String()
	deadline := time.Now().Add(3 * time.Second)
	var body string
	for time.Now().Before(deadline) {
		resp, err := http.Get("http://" + addr + "/metrics")
		if err == nil {
			b, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			body = string(b)
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if body == "" {
		t.Fatal("metrics 端口没起来")
	}
	if !strings.Contains(body, "go_goroutines") {
		t.Fatalf("/metrics 内容不对: %s", body)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := rt.Close(ctx); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := rt.Close(ctx); err != nil {
		t.Fatalf("close 应幂等: %v", err)
	}
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("serve 返回错误: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ServeHTTP 没退出")
	}
}

// ServerOptionsFor/DialOptionsFor 只是拼接;nil runtime 要原样返回。
func TestOptionHelpers(t *testing.T) {
	if got := ServerOptionsFor(nil, nil); len(got) != 0 {
		t.Fatalf("nil runtime 应返回原 slice: %v", got)
	}
	rt, err := Setup(context.Background(), Settings{Logs: LogsConfig{Level: "error"}})
	if err != nil {
		t.Fatalf("setup: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()
	if got := ServerOptionsFor(nil, rt); len(got) != 1 {
		t.Fatalf("ServerOptionsFor = %d options", len(got))
	}
	if got := DialOptionsFor(nil, rt); len(got) != 1 {
		t.Fatalf("DialOptionsFor = %d options", len(got))
	}
}

// 负采样率/为 0 时走默认值,不能把「没配」误变成「完全丢 span」。
func TestSampleRatioDefault(t *testing.T) {
	var s Settings
	s.SetDefaults("svc")
	if s.Traces.SampleRatio != 0.1 {
		t.Fatalf("sample ratio = %v", s.Traces.SampleRatio)
	}
	s.Traces.SampleRatio = -1
	s.SetDefaults("svc")
	if s.Traces.SampleRatio != 0.1 {
		t.Fatalf("负数应回到默认: %v", s.Traces.SampleRatio)
	}
}
