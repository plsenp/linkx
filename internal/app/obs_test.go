package app

import (
	"context"
	"testing"

	"github.com/plsenp/linkx/internal/obs"
)

// InitObs 必须:填默认 service 名、不因零配置失败(metrics 不监听、traces
// no-op)、并返回可用的 logger。八個进餐入口共用这一条初始化,顺序错了
// (比如漏 RunHTTP)只会在运行时的指标端点上暴露。
func TestInitObsZeroConfig(t *testing.T) {
	rt, log, err := InitObs(context.Background(), "linkx-test", obs.Settings{})
	if err != nil {
		t.Fatalf("InitObs: %v", err)
	}
	t.Cleanup(rt.Shutdown)
	if log == nil {
		t.Fatal("InitObs 应返回 logger")
	}
	if rt.HasHTTP() {
		t.Fatal("未配置 obs.metrics.listen 时不该开端口")
	}
	if rt.Log() != log {
		t.Fatal("返回的 logger 应与 Runtime.Log() 一致")
	}
}

// service 名为空是调用方 bug 的常见形态;InitObs 用传入的 service 兜底,
// 保证日志/指标/trace 至少有一个可区分的 name。
func TestInitObsEmptyServiceFallsBack(t *testing.T) {
	rt, _, err := InitObs(context.Background(), "", obs.Settings{})
	if err != nil {
		t.Fatalf("InitObs: %v", err)
	}
	rt.Shutdown()
}
