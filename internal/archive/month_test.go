package archive

import (
	"testing"
	"time"
)

// TestEnumerateMonthsOldestFirst 守 AR-02 的语义:枚举必须从最老的可封存月
// 开始向后推进。
//
// 原实现从最新月份往回取 3 个:归档停摆半年后恢复,每次运行都还是取最新的
// 3 个月,更老的月份永远轮不到(热表 MIN(ts) 不前进),90 天热窗口契约
// 永久失效。
func TestEnumerateMonthsOldestFirst(t *testing.T) {
	month := func(y int, m time.Month) time.Time {
		return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
	}

	oldest := month(2026, time.January)
	last := month(2026, time.June) // 可封存 1..6 月

	got := enumerateMonths(oldest, last, 3)
	want := []time.Time{month(2026, time.January), month(2026, time.February), month(2026, time.March)}
	if len(got) != len(want) {
		t.Fatalf("months = %v, want %v", got, want)
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			t.Fatalf("months = %v, want %v", got, want)
		}
	}

	// 停摆 6 个月后第一次恢复只处理最老的 3 个;下一次(老数据删掉后
	// MIN(ts) 前进)自然从 4 月开始 —— 逐步追平,不会漏。
	next := enumerateMonths(month(2026, time.April), last, 3)
	wantNext := []time.Time{month(2026, time.April), month(2026, time.May), month(2026, time.June)}
	for i := range wantNext {
		if !next[i].Equal(wantNext[i]) {
			t.Fatalf("next months = %v, want %v", next, wantNext)
		}
	}
}

func TestEnumerateMonthsEdges(t *testing.T) {
	month := func(y int, m time.Month) time.Time {
		return time.Date(y, m, 1, 0, 0, 0, 0, time.UTC)
	}

	if got := enumerateMonths(month(2026, time.March), month(2026, time.January), 3); got != nil {
		t.Fatalf("oldest after last must yield nil, got %v", got)
	}
	if got := enumerateMonths(month(2026, time.January), month(2026, time.January), 3); len(got) != 1 {
		t.Fatalf("single month = %v, want one element", got)
	}
	if got := enumerateMonths(month(2026, time.January), month(2026, time.December), 0); got != nil {
		t.Fatalf("max<=0 must yield nil, got %v", got)
	}
}
