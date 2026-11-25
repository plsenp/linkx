package wire

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/pusher"
	seq "github.com/plsenp/linkx/internal/sequencer"
	"github.com/plsenp/linkx/internal/store"
)

// 形态 A(cmd/core 内嵌)与形态 B(cmd/sequencer、cmd/store、cmd/pusher)
// 必须注册出完全相同的指标名。之前两处各写一份时 help 文本已经漂移过,
// 漂移的指标会让告警规则在形态切换后静默失效。
//
// 反向验证:删掉注册代码里的任意一行,这个测试会因为抓不到指标名而变红。
func TestRegisterMetricsNames(t *testing.T) {
	mx := obs.NewMetrics()
	RegisterSequencerMetrics(mx, func() seq.Stats {
		return seq.Stats{Processed: 1, DedupEntries: 2, Inflight: 3}
	})
	RegisterStoreMetrics(mx, func() store.Stats {
		return store.Stats{Stored: 1}
	})
	RegisterPusherMetrics(mx, func() pusher.Stats {
		return pusher.Stats{Messages: 1}
	})

	rec := httptest.NewRecorder()
	mx.Handler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	body := rec.Body.String()

	want := []string{
		"linkx_sequencer_processed_total",
		"linkx_sequencer_duplicates_total",
		"linkx_sequencer_invalid_total",
		"linkx_sequencer_snapshots_total",
		"linkx_sequencer_snapshot_failures_total",
		"linkx_sequencer_event_dedup_errors_total",
		"linkx_sequencer_dedup_entries",
		"linkx_sequencer_inflight",
		"linkx_store_stored_total",
		"linkx_store_duplicates_total",
		"linkx_store_invalid_total",
		"linkx_pusher_messages_total",
		"linkx_pusher_delivered_total",
		"linkx_pusher_failed_total",
		"linkx_pusher_offline_total",
		"linkx_pusher_no_route_total",
		"linkx_pusher_dead_total",
	}
	for _, name := range want {
		if !strings.Contains(body, name) {
			t.Errorf("指标 %s 未注册到 /metrics", name)
		}
	}
}
