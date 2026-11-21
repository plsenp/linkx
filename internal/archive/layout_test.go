package archive

import (
	"bytes"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/seqmsg"
)

func TestMonth(t *testing.T) {
	// 中旬的任何时刻都归到当月一日。
	in := time.Date(2026, 7, 15, 10, 30, 45, 0, time.UTC).UnixMilli()
	got := Month(in)
	want := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("Month = %v, want %v", got, want)
	}
	if MonthLabel(got) != "2026-07" {
		t.Fatalf("MonthLabel = %q", MonthLabel(got))
	}
}

// 跨年边界:12 月的下一个月是次年 1 月,不能靠 m+1 的数字运算。
func TestMonthRangeYearBoundary(t *testing.T) {
	from, to := MonthRange(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	if MonthLabel(time.UnixMilli(from).UTC()) != "2026-12" {
		t.Fatalf("from 落在 %s", MonthLabel(time.UnixMilli(from).UTC()))
	}
	if MonthLabel(time.UnixMilli(to).UTC()) != "2027-01" {
		t.Fatalf("to 落在 %s", MonthLabel(time.UnixMilli(to).UTC()))
	}
}

// shard 必须稳定:同一个 conv_id 在任何进程、任何版本里都得落到同一个前缀,
// 否则已经写好的对象就找不到自己的目录了。
func TestShardStable(t *testing.T) {
	a := Shard("g:10086")
	b := Shard("g:10086")
	if a != b || len(a) != 2 {
		t.Fatalf("Shard = %q / %q", a, b)
	}
	if Shard("g:10086") == Shard("g:10087") {
		t.Log("碰撞不致命,只是两个会话共享前缀目录")
	}
}

func TestArchiveKey(t *testing.T) {
	got := ArchiveKey("g:10086", time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC), 1024, 8891)
	want := Shard("g:10086") + "/g:10086/2026-07.1024-8891.jsonl.zst"
	if got != want {
		t.Fatalf("ArchiveKey = %q, want %q", got, want)
	}
}

// conv_id 里出现斜杠时不能让它改变目录层级。
func TestArchiveKeySlashSafe(t *testing.T) {
	got := ArchiveKey("g/1", time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC), 1, 2)
	if bytes.Count([]byte(got), []byte("/")) != 2 {
		t.Fatalf("key 里的层级数不对: %q", got)
	}
}

func TestExportKey(t *testing.T) {
	got := ExportKey("g:1", "abc123")
	want := "export/" + Shard("g:1") + "/g:1/abc123.jsonl.gz"
	if got != want {
		t.Fatalf("ExportKey = %q, want %q", got, want)
	}
}

// JSONL 往返要能保住二进制 body。base64 由 encoding/json 负责,这里验的是
// 我们没在中间做任何多余的转换。
func TestJSONLRoundTrip(t *testing.T) {
	msgs := []seqmsg.Message{
		{Seq: 1, Sender: 1001, Kind: "", Body: []byte{0x00, 0xff, 0x10}, Ts: 1700000000000},
		{Seq: 2, Sender: 1002, Kind: "conv_event", Body: []byte(`{"type":1}`), Ts: 1700000000001},
	}
	var buf bytes.Buffer
	rows, _, err := writeJSONL(&buf, msgs)
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if rows != 2 {
		t.Fatalf("rows = %d", rows)
	}

	var got []seqmsg.Message
	if err := readJSONL(&buf, func(m seqmsg.Message) error {
		got = append(got, m)
		return nil
	}); err != nil {
		t.Fatalf("read: %v", err)
	}
	if len(got) != len(msgs) {
		t.Fatalf("got %d, want %d", len(got), len(msgs))
	}
	for i := range msgs {
		if got[i].Seq != msgs[i].Seq || got[i].Sender != msgs[i].Sender ||
			got[i].Kind != msgs[i].Kind || got[i].Ts != msgs[i].Ts ||
			!bytes.Equal(got[i].Body, msgs[i].Body) {
			t.Fatalf("第 %d 条不一致: %+v vs %+v", i, got[i], msgs[i])
		}
	}
}

func TestFilterDirection(t *testing.T) {
	msgs := []seqmsg.Message{{Seq: 1}, {Seq: 2}, {Seq: 3}, {Seq: 4}}

	back := filterDirection(msgs, DirBackward, 3)
	if len(back) != 2 || back[0].Seq != 1 || back[1].Seq != 2 {
		t.Fatalf("BACKWARD anchor=3 => %v", back)
	}

	fwd := filterDirection(msgs, DirForward, 2)
	if len(fwd) != 2 || fwd[0].Seq != 3 || fwd[1].Seq != 4 {
		t.Fatalf("FORWARD anchor=2 => %v", fwd)
	}

	// anchor=0 表示不设边界。
	if got := filterDirection(msgs, DirBackward, 0); len(got) != 4 {
		t.Fatalf("anchor=0 不应过滤,得到 %d 条", len(got))
	}
}
