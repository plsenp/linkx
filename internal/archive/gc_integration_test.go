package archive_test

// GC 的集成测试:回收过期导出产物、过期任务行、孤儿对象,以及把
// 「索引在、对象没了」收敛成 EXPIRED。
//
// 需要真实 PG 与 S3(与 archive_integration_test.go 共用 TestMain)。
// 所有断言都看一眼对象存储,不只看 PG —— GC 的正确性有一半在对象那一侧。

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/archive"
)

func TestGCExpiredExportObject(t *testing.T) {
	resetData(t)
	ctx := context.Background()

	const (
		taskID = "t-expired-obj"
		conv   = "g:gc1"
	)
	key := archive.ExportKey(conv, taskID)
	putObject(t, key, 64)
	now := time.Now().UnixMilli()
	// object_expires_at 在过去:产物该删,行还要留着(客户端可能要查结果)。
	insertTask(t, taskID, conv, archive.StatusReady, key, now, now-1000)

	c := archive.NewCollector(testPool, testBlob, archive.GCConfig{}, quietLog)
	st, err := c.RunOnce(ctx)
	if err != nil {
		t.Fatalf("gc: %v", err)
	}
	if st.ExportObjects != 1 {
		t.Fatalf("ExportObjects = %d, want 1", st.ExportObjects)
	}
	if objectExists(t, key) {
		t.Fatal("过期产物的对象还在")
	}

	var objKey string
	var status int16
	var rows int64
	err = testPool.QueryRow(ctx,
		`SELECT object_key, status, rows FROM conv_msg_cold_export WHERE task_id=$1`, taskID).
		Scan(&objKey, &status, &rows)
	if err != nil {
		t.Fatalf("任务行应当保留(客户端还要查结果): %v", err)
	}
	if objKey != "" {
		t.Fatalf("object_key = %q, want 空", objKey)
	}
	if status != archive.StatusReady || rows != 1 {
		t.Fatalf("行被改坏了: status=%d rows=%d", status, rows)
	}
}

func TestGCExpiredExportRow(t *testing.T) {
	resetData(t)
	ctx := context.Background()

	const (
		taskID = "t-old-row"
		conv   = "g:gc2"
	)
	key := archive.ExportKey(conv, taskID)
	putObject(t, key, 64)
	now := time.Now().UnixMilli()
	// 8 天前建的 READY 任务:超过 7 天的行保留期。产物本身还没到 24 小时
	// 那个检查(已经过期了也无所谓,两条路径都以「行没了」收场)。
	insertTask(t, taskID, conv, archive.StatusReady, key, now-8*24*3600*1000, now+3600*1000)

	c := archive.NewCollector(testPool, testBlob, archive.GCConfig{}, quietLog)
	st, err := c.RunOnce(ctx)
	if err != nil {
		t.Fatalf("gc: %v", err)
	}
	if st.ExportRows != 1 {
		t.Fatalf("ExportRows = %d, want 1", st.ExportRows)
	}
	var n int
	if err := testPool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg_cold_export WHERE task_id=$1`, taskID).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatal("过期任务行还在")
	}
	if objectExists(t, key) {
		t.Fatal("行删了但对象还在 —— 那个对象再没有任何引用,只能等孤儿扫描")
	}
}

func TestGCKeepsLiveExport(t *testing.T) {
	resetData(t)
	ctx := context.Background()

	const (
		taskID = "t-live"
		conv   = "g:gc3"
	)
	key := archive.ExportKey(conv, taskID)
	putObject(t, key, 32)
	now := time.Now().UnixMilli()
	insertTask(t, taskID, conv, archive.StatusReady, key, now, now+3600*1000)

	c := archive.NewCollector(testPool, testBlob, archive.GCConfig{}, quietLog)
	if _, err := c.RunOnce(ctx); err != nil {
		t.Fatalf("gc: %v", err)
	}
	if !objectExists(t, key) {
		t.Fatal("还没过期的产物被删了")
	}
	var objKey string
	if err := testPool.QueryRow(ctx,
		`SELECT object_key FROM conv_msg_cold_export WHERE task_id=$1`, taskID).Scan(&objKey); err != nil {
		t.Fatalf("任务行没了: %v", err)
	}
	if objKey != key {
		t.Fatalf("object_key = %q", objKey)
	}
}

// 孤儿回收的三条边界:该删的删、在索引里的留、看不懂的不动。
func TestGCDeletesOrphansOnly(t *testing.T) {
	resetData(t)
	ctx := context.Background()

	// 一个真归档对象:索引里有一行,不该被当孤儿。
	mustArchive(t, "g:gc4", 3)
	var liveKey string
	if err := testPool.QueryRow(ctx,
		`SELECT object_key FROM conv_msg_cold_index WHERE conv_id='g:gc4'`).Scan(&liveKey); err != nil {
		t.Fatalf("取归档 key: %v", err)
	}

	orphanArchive := "ab/g:ghost/2020-01.1-9.jsonl.zst"
	orphanExport := "export/cd/g:ghost/0123456789abcdef.jsonl.gz"
	unknown := "some/other/thing.bin"
	putObject(t, orphanArchive, 16)
	putObject(t, orphanExport, 16)
	putObject(t, unknown, 16)

	// 对象的 LastModified 由服务端决定,精度可能是秒。宽限期设 1 秒
	// 就必然要求测试等过一秒 —— 没有别的办法把「刚写的」和「很久以前的」
	// 区分开,而那正是宽限期存在的理由。
	time.Sleep(1100 * time.Millisecond)

	c := archive.NewCollector(testPool, testBlob, archive.GCConfig{OrphanGrace: time.Second}, quietLog)
	if _, err := c.RunOnce(ctx); err != nil {
		t.Fatalf("gc: %v", err)
	}

	if objectExists(t, orphanArchive) {
		t.Error("孤儿归档对象没被删")
	}
	if objectExists(t, orphanExport) {
		t.Error("孤儿导出对象没被删(任务行已经不存在了)")
	}
	if !objectExists(t, unknown) {
		t.Error("看不懂的对象被删了 —— GC 绝不能碰自己不认识的 key")
	}
	if !objectExists(t, liveKey) {
		t.Error("索引里的归档对象被当成孤儿删了")
	}
}

// 「索引在、对象没了」必须收敛成 EXPIRED,而不是继续答 ARCHIVED。
//
// 这个状态的来源几乎只有一个:purge「先删对象、再删索引」中间崩了。
// 留着的后果是客户端建一个必然失败的导出任务,而失败原因没人看得懂。
func TestGCDanglingIndexBecomesExpired(t *testing.T) {
	resetData(t)
	ctx := context.Background()

	const (
		conv = "g:gc5"
		key  = "ab/g:gc5/2020-01.1-10.jsonl.zst" // 从来没写过的 key
	)
	now := time.Now().UnixMilli()
	if _, err := testPool.Exec(ctx, `
		INSERT INTO conv_msg_cold_index
			(conv_id, from_seq, to_seq, from_ts, to_ts, object_key, rows, bytes, created_at)
		VALUES ($1,1,10,$2,$3,$4,10,100,$2)`, conv, now-86400000, now-80000000, key); err != nil {
		t.Fatalf("插索引: %v", err)
	}

	idx := archive.NewIndex(testPool)
	if st, err := idx.Older(ctx, conv, 100); err != nil || st != archive.OlderArchived {
		t.Fatalf("GC 之前 older = %v (err=%v), want ARCHIVED", st, err)
	}

	c := archive.NewCollector(testPool, testBlob, archive.GCConfig{}, quietLog)
	st, err := c.RunOnce(ctx)
	if err != nil {
		t.Fatalf("gc: %v", err)
	}
	if st.DanglingIndex != 1 {
		t.Fatalf("DanglingIndex = %d, want 1", st.DanglingIndex)
	}

	var n int
	if err := testPool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg_cold_index WHERE conv_id=$1`, conv).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	if n != 0 {
		t.Fatal("悬空索引行还在")
	}
	// 水位必须一起推上去:只删索引行会让 older 退回 NONE,那是谎报「到底了」。
	var floor int64
	if err := testPool.QueryRow(ctx,
		`SELECT purged_before_seq FROM conv_msg_cold_floor WHERE conv_id=$1`, conv).Scan(&floor); err != nil {
		t.Fatalf("floor 没写: %v", err)
	}
	if floor != 10 {
		t.Fatalf("floor = %d, want 10", floor)
	}
	if st, err := idx.Older(ctx, conv, 100); err != nil || st != archive.OlderExpired {
		t.Fatalf("GC 之后 older = %v (err=%v), want EXPIRED", st, err)
	}
}

// ---- 辅助 ----

func putObject(t *testing.T, key string, size int) {
	t.Helper()
	body := bytes.Repeat([]byte("x"), size)
	if err := testBlob.Put(context.Background(), key, bytes.NewReader(body), int64(size)); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func objectExists(t *testing.T, key string) bool {
	t.Helper()
	_, err := testBlob.Stat(context.Background(), key)
	switch {
	case err == nil:
		return true
	case errors.Is(err, archive.ErrNotFound):
		return false
	default:
		t.Fatalf("stat %s: %v", key, err)
		return false
	}
}

// insertTask 直接写一行任务,绕过 Exporter。GC 的输出是「表里有什么」,
// 不经过导出流程才能把每个状态单独摆出来。
func insertTask(t *testing.T, id, conv string, status int16, key string, createdAt, objectExpiresAt int64) {
	t.Helper()
	_, err := testPool.Exec(context.Background(), `
		INSERT INTO conv_msg_cold_export
			(task_id, conv_id, uid, direction, anchor_seq, max_msgs, status,
			 object_key, rows, bytes, first_seq, last_seq, has_more_cold,
			 token, token_expires_at, object_expires_at, attempts, error, created_at, updated_at)
		VALUES ($1,$2,1001,1,0,100,$3,$4,1,10,1,1,false,'tok',$5,$6,1,'',$7,$7)`,
		id, conv, status, key, time.Now().Add(time.Hour).UnixMilli(), objectExpiresAt, createdAt)
	if err != nil {
		t.Fatalf("插入任务 %s: %v", id, err)
	}
}

// TestGCSweepCursorClearedAfterFullScan 验证 AR-04 的游标生命周期:
// 一轮扫完(没有更多索引行)后游标必须清零,下一轮才从头开始。
// 扫到一半崩溃/超时则保留游标,重启后从断点继续 —— 分段测试见
// TestGCDanglingIndexBecomesExpired 的 Batch 设置。
func TestGCSweepCursorClearedAfterFullScan(t *testing.T) {
	resetData(t)
	ctx := context.Background()

	c := archive.NewCollector(testPool, testBlob, archive.GCConfig{Batch: 1}, quietLog)
	if _, err := c.RunOnce(ctx); err != nil {
		t.Fatalf("gc: %v", err)
	}

	var conv string
	var from int64
	err := testPool.QueryRow(ctx,
		`SELECT cursor_conv, cursor_from FROM archive_gc_cursor WHERE name='dangling'`).Scan(&conv, &from)
	if err != nil {
		t.Fatalf("cursor row: %v", err)
	}
	if conv != "" || from != 0 {
		t.Fatalf("cursor = (%q,%d), want cleared after full scan", conv, from)
	}
}
