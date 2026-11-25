package seqrun

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/plsenp/linkx/internal/obs"
	seq "github.com/plsenp/linkx/internal/sequencer"
)

// 形态 A(cmd/core 内嵌)与形态 B(cmd/sequencer)必须注册出完全相同的指标名。
// 反向验证:删掉注册代码里的任意一行,这个测试会因为抓不到指标名而变红。
func TestRegisterSequencerMetricsNames(t *testing.T) {
	mx := obs.NewMetrics()
	RegisterSequencerMetrics(mx, func() seq.Stats {
		return seq.Stats{Processed: 1, DedupEntries: 2, Inflight: 3}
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
	}
	for _, name := range want {
		if !strings.Contains(body, name) {
			t.Errorf("指标 %s 未注册到 /metrics", name)
		}
	}
}
