package seqmsg

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/internal/sequencer"
)

func be8(v int64) []byte {
	return binary.BigEndian.AppendUint64(make([]byte, 0, 8), uint64(v))
}

func rec(key string, headers ...kgo.RecordHeader) *kgo.Record {
	return &kgo.Record{
		Key:       []byte(key),
		Value:     []byte("body"),
		Timestamp: time.UnixMilli(1_700_000_000_000),
		Headers:   headers,
	}
}

func TestParse(t *testing.T) {
	t.Run("full record", func(t *testing.T) {
		m, err := Parse(rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(7)},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1001")},
			kgo.RecordHeader{Key: sequencer.HdrKind, Value: []byte("conv_event")},
			kgo.RecordHeader{Key: sequencer.HdrDevice, Value: []byte("ios")},
			kgo.RecordHeader{Key: sequencer.HdrTraceParent, Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")},
			kgo.RecordHeader{Key: sequencer.HdrRawOffset, Value: be8(42)},
		))
		if err != nil {
			t.Fatalf("unexpected: %v", err)
		}
		if m.Conv != "g:1" || m.Seq != 7 || m.Sender != 1001 ||
			m.Kind != "conv_event" || m.Device != "ios" ||
			m.TraceParent != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" ||
			m.RawOffset != 42 {
			t.Fatalf("decoded = %+v", m)
		}
		if m.Ts != 1_700_000_000_000 {
			t.Fatalf("ts = %d", m.Ts)
		}
		if string(m.Body) != "body" {
			t.Fatalf("body = %q", m.Body)
		}
	})

	t.Run("user message has empty kind", func(t *testing.T) {
		m, err := Parse(rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(1)},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1001")},
		))
		if err != nil {
			t.Fatalf("unexpected: %v", err)
		}
		if m.Kind != "" {
			t.Fatalf("kind = %q, want empty", m.Kind)
		}
	})

	// 这一类必须报错:它们无法落库(主键缺值),跳过才不会让分区卡住。
	bad := []struct {
		name string
		r    *kgo.Record
	}{
		{"empty key", rec("",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(1)},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1")},
		)},
		{"missing seq", rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1")},
		)},
		{"zero seq", rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(0)},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1")},
		)},
		{"negative seq", rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(-1)},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1")},
		)},
		{"seq header wrong width", rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: []byte{1, 2, 3}},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1")},
		)},
		{"missing sender", rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(1)},
		)},
		{"sender not a number", rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(1)},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("abc")},
		)},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := Parse(tc.r); err == nil {
				t.Fatal("want error")
			}
		})
	}

	// raw_offset 缺失不致命:它只用于排障,不影响主键与展示。
	t.Run("missing raw_offset is tolerated", func(t *testing.T) {
		m, err := Parse(rec("g:1",
			kgo.RecordHeader{Key: sequencer.HdrSeq, Value: be8(3)},
			kgo.RecordHeader{Key: sequencer.HdrSender, Value: []byte("1")},
		))
		if err != nil {
			t.Fatalf("unexpected: %v", err)
		}
		if m.RawOffset != 0 {
			t.Fatalf("raw_offset = %d, want 0", m.RawOffset)
		}
	})
}
