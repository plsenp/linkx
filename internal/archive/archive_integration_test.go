package archive_test

// 集成测试:归档往返、导出裁剪、purge。需要真实 PG 与 S3 兼容存储。
//
//	PG_TEST_DSN=postgres://postgres:postgres@127.0.0.1:55432/linkx?sslmode=disable
//	S3_TEST_ENDPOINT=127.0.0.1:58333
//
// 两者缺一就跳过。e2e/docker-compose.yml 里有对应的容器。

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/klauspost/compress/zstd"
	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"

	"github.com/plsenp/linkx/internal/archive"
	"github.com/plsenp/linkx/internal/seqmsg"
)

var (
	testPool *pgxpool.Pool
	testBlob *archive.S3
	testCfg  = archive.Config{
		HotWindow:         72 * time.Hour,
		Retention:         100 * 24 * time.Hour,
		BatchConvs:        50,
		ExportConcurrency: 2,
	}
	quietLog = slog.New(slog.NewTextHandler(io.Discard, nil))
)

// 测试用的封存月:两个月前的那个自然月。用「两个月前」而不是固定日期,
// 是因为 `sealedMonths` 的判据是 now-HotWindow,写死日期过几个月就失效。
func sealedMonth() time.Time {
	return archive.Month(time.Now().AddDate(0, -2, 0).UnixMilli())
}

func TestMain(m *testing.M) {
	dsn := os.Getenv("PG_TEST_DSN")
	endpoint := os.Getenv("S3_TEST_ENDPOINT")
	if dsn == "" || endpoint == "" {
		// 不在这里 exit:让每个测试自己 skip,`go test` 的输出里才能看到
		// 「有测试被跳过」而不是一个假装通过的 ok。
		os.Exit(m.Run())
	}
	ctx := context.Background()

	// 独立的 schema:store 包的集成测试也在同一个库里 DROP/CREATE conv_msg,
	// 两个包并行跑(run test ./... 默认并行)会互相把表拆掉。
	// 所有连接都带 search_path,迁移 SQL 里的裸表名就落在这个 schema 里。
	admin, err := pgx.Connect(ctx, dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect pg: %v\n", err)
		os.Exit(1)
	}
	if _, err := admin.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS archive_test`); err != nil {
		fmt.Fprintf(os.Stderr, "create schema: %v\n", err)
		os.Exit(1)
	}
	_ = admin.Close(ctx)

	pcfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse dsn: %v\n", err)
		os.Exit(1)
	}
	pcfg.ConnConfig.RuntimeParams["search_path"] = "archive_test"
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect pg: %v\n", err)
		os.Exit(1)
	}
	testPool = pool
	if err := buildSchema(ctx, pool); err != nil {
		fmt.Fprintf(os.Stderr, "schema: %v\n", err)
		os.Exit(1)
	}

	cli, err := minio.New(endpoint, &minio.Options{
		Creds: credentials.NewStaticV4("linkx", "linkx-secret", ""),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "minio: %v\n", err)
		os.Exit(1)
	}
	const bucket = "linkx-cold-test"
	if ok, err := cli.BucketExists(ctx, bucket); err != nil {
		fmt.Fprintf(os.Stderr, "bucket exists: %v\n", err)
		os.Exit(1)
	} else if !ok {
		if err := cli.MakeBucket(ctx, bucket, minio.MakeBucketOptions{}); err != nil {
			fmt.Fprintf(os.Stderr, "make bucket: %v\n", err)
			os.Exit(1)
		}
	}
	testBlob, err = archive.NewS3(ctx, archive.S3Config{
		Endpoint: endpoint, Bucket: bucket,
		AccessKey: "linkx", SecretKey: "linkx-secret", Prefix: "v1",
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "s3: %v\n", err)
		os.Exit(1)
	}

	os.Exit(m.Run())
}

// buildSchema 按顺序跑 0006 / 0007 / 0008:0007 是分区化迁移,它假设
// conv_msg 已经是 0006 建好的普通表。
func buildSchema(ctx context.Context, pool *pgxpool.Pool) error {
	cfg := pool.Config().ConnConfig.Copy()
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close(ctx) }()

	if _, err := conn.Exec(ctx, `DROP TABLE IF EXISTS conv_msg, conv_msg_cold_index,
		conv_msg_cold_floor, conv_msg_cold_export CASCADE`); err != nil {
		return err
	}
	for _, f := range []string{
		"../../migrations/0006_msg.sql",
		"../../migrations/0007_msg_partition.sql",
		"../../migrations/0008_cold.sql",
		"../../migrations/0016_export_dedup.sql", // 导出任务去重唯一索引(AR-03)
		"../../migrations/0017_gc_cursor.sql",    // GC 悬空扫描游标(AR-04)
	} {
		b, err := os.ReadFile(f)
		if err != nil {
			return err
		}
		if _, err := conn.Exec(ctx, string(b)); err != nil {
			return fmt.Errorf("%s: %w", f, err)
		}
	}
	return nil
}

// resetData 清空三张表。分区表用 TRUNCATE 会覆盖所有分区。
func resetData(t *testing.T) {
	t.Helper()
	need(t)
	ctx := context.Background()
	for _, tbl := range []string{"conv_msg", "conv_msg_cold_index", "conv_msg_cold_floor", "conv_msg_cold_export"} {
		if _, err := testPool.Exec(ctx, "TRUNCATE "+tbl); err != nil {
			t.Fatalf("truncate %s: %v", tbl, err)
		}
	}
}

// need 在缺少集成环境时跳过测试。
func need(t *testing.T) {
	t.Helper()
	if testPool == nil || testBlob == nil {
		t.Skip("PG_TEST_DSN / S3_TEST_ENDPOINT 未设置,跳过 archive 集成测试")
	}
}

// seed 插入 n 条消息,ts 落在 month 内的第 2 天(避开月初边界)。
func seed(t *testing.T, convID string, fromSeq int64, n int, month time.Time) {
	t.Helper()
	ctx := context.Background()
	base := month.AddDate(0, 0, 1).Add(12 * time.Hour).UnixMilli()
	for i := 0; i < n; i++ {
		_, err := testPool.Exec(ctx, `
			INSERT INTO conv_msg (conv_id, seq, sender, kind, body, ts, raw_offset, stored_ts)
			VALUES ($1,$2,$3,'',$4,$5,$6,$7)`,
			convID, fromSeq+int64(i), 1001, []byte(fmt.Sprintf("msg-%d", fromSeq+int64(i))),
			base+int64(i)*1000, fromSeq+int64(i), base)
		if err != nil {
			t.Fatalf("seed %s seq %d: %v", convID, fromSeq+int64(i), err)
		}
	}
}

func hotRows(t *testing.T, convID string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM conv_msg WHERE conv_id=$1`, convID).Scan(&n); err != nil {
		t.Fatalf("count hot: %v", err)
	}
	return n
}

func coldObjects(t *testing.T, convID string) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(),
		`SELECT count(*) FROM conv_msg_cold_index WHERE conv_id=$1`, convID).Scan(&n); err != nil {
		t.Fatalf("count cold: %v", err)
	}
	return n
}

func readColdMessages(t *testing.T, key string) []seqmsg.Message {
	t.Helper()
	rc, err := testBlob.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	defer func() { _ = rc.Close() }()
	msgs, err := decodeZstdJSONL(rc)
	if err != nil {
		t.Fatalf("decode %s: %v", key, err)
	}
	return msgs
}

// decodeZstdJSONL 是归档对象的解码器。测试里独立实现一份,不复用
// archive 包内部的 readJSONL:归档格式是对外承诺,用被测实现的解码器
// 去验自己写出来的东西,格式错了也看不出来。
func decodeZstdJSONL(r io.Reader) ([]seqmsg.Message, error) {
	zr, err := zstd.NewReader(r)
	if err != nil {
		return nil, err
	}
	defer zr.Close()
	dec := json.NewDecoder(zr)
	var out []seqmsg.Message
	for {
		var rec struct {
			Seq    int64  `json:"seq"`
			Sender int64  `json:"sender"`
			Kind   string `json:"kind"`
			Body   []byte `json:"body"`
			TS     int64  `json:"ts"`
		}
		err := dec.Decode(&rec)
		if errors.Is(err, io.EOF) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		out = append(out, seqmsg.Message{Seq: rec.Seq, Sender: rec.Sender, Kind: rec.Kind, Body: rec.Body, Ts: rec.TS})
	}
}

// ---- 归档 ----

func TestArchiveMovesSealedMonthOnly(t *testing.T) {
	resetData(t)
	old, hot := sealedMonth(), time.Now().Add(-time.Hour)
	seed(t, "g:1", 1, 5, old)
	seed(t, "g:2", 1, 3, old)
	seed(t, "g:3", 1, 4, hot) // 热区,不该被搬

	w := archive.NewWriter(testPool, testBlob, testCfg, quietLog)
	st, err := w.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if st.Convs != 2 || st.Rows != 8 {
		t.Fatalf("统计不对: %+v", st)
	}
	if hotRows(t, "g:1") != 0 || hotRows(t, "g:2") != 0 {
		t.Fatalf("封存月的行没删干净")
	}
	if hotRows(t, "g:3") != 4 {
		t.Fatalf("热区被误删: %d 行", hotRows(t, "g:3"))
	}
	if coldObjects(t, "g:1") != 1 || coldObjects(t, "g:2") != 1 {
		t.Fatalf("索引行数不对")
	}

	var key string
	if err := testPool.QueryRow(context.Background(),
		`SELECT object_key FROM conv_msg_cold_index WHERE conv_id='g:1'`).Scan(&key); err != nil {
		t.Fatalf("取 key: %v", err)
	}
	msgs := readColdMessages(t, key)
	if len(msgs) != 5 || msgs[0].Seq != 1 || msgs[4].Seq != 5 {
		t.Fatalf("对象内容不对: %d 条,首 %d 尾 %d", len(msgs), msgs[0].Seq, msgs[len(msgs)-1].Seq)
	}
	if string(msgs[2].Body) != "msg-3" {
		t.Fatalf("body 不一致: %q", msgs[2].Body)
	}
}

// 归档器重复跑不能产生副作用。这是它敢做成「每次全扫描、无 checkpoint」
// 的前提。
func TestArchiveIdempotent(t *testing.T) {
	resetData(t)
	seed(t, "g:10", 1, 5, sealedMonth())
	w := archive.NewWriter(testPool, testBlob, testCfg, quietLog)

	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("第一轮: %v", err)
	}
	st, err := w.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("第二轮: %v", err)
	}
	if st.Convs != 0 || st.Objects != 0 {
		t.Fatalf("第二轮不该再搬任何东西: %+v", st)
	}
	if coldObjects(t, "g:10") != 1 {
		t.Fatalf("索引行重复了")
	}
}

// Put 失败时热表必须原样不动。这是「对象先写、PG 后提交」里最要紧的一半:
// 反过来的顺序在这个用例下会丢掉全部消息。
func TestArchiveKeepsHotRowsWhenPutFails(t *testing.T) {
	resetData(t)
	seed(t, "g:20", 1, 3, sealedMonth())

	w := archive.NewWriter(testPool, &failingBlob{err: errors.New("boom")}, testCfg, quietLog)
	if _, err := w.RunOnce(context.Background()); err == nil {
		t.Fatal("期望 Put 失败")
	}
	if hotRows(t, "g:20") != 3 {
		t.Fatalf("Put 失败却删了热行: 剩 %d", hotRows(t, "g:20"))
	}
	if coldObjects(t, "g:20") != 0 {
		t.Fatal("Put 失败却写了索引")
	}
}

type failingBlob struct{ err error }

func (f *failingBlob) Put(context.Context, string, io.Reader, int64) error { return f.err }
func (f *failingBlob) Get(context.Context, string) (io.ReadCloser, error)  { return nil, f.err }
func (f *failingBlob) Stat(context.Context, string) (int64, error)         { return 0, f.err }
func (f *failingBlob) Delete(context.Context, string) error                { return f.err }

// ---- 导出 ----

// fakeAccess 让测试能直接控制权限判定,不依赖 conv 表。
type fakeAccess struct {
	allow bool
	err   error
	calls int
}

func (f *fakeAccess) CanAccess(context.Context, string, int64) (bool, error) {
	f.calls++
	return f.allow, f.err
}

func mustArchive(t *testing.T, convID string, n int) {
	t.Helper()
	seed(t, convID, 1, n, sealedMonth())
	w := archive.NewWriter(testPool, testBlob, testCfg, quietLog)
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("归档: %v", err)
	}
}

func runExport(t *testing.T, e *archive.Exporter) {
	t.Helper()
	if _, err := e.RunOnce(context.Background()); err != nil {
		t.Fatalf("导出: %v", err)
	}
}

func waitTask(t *testing.T, tasks *archive.Tasks, id string, uid int64) archive.Task {
	t.Helper()
	tk, err := tasks.Get(context.Background(), id, uid)
	if err != nil {
		t.Fatalf("取任务: %v", err)
	}
	return tk
}

func decodeExportMessages(t *testing.T, key string) []seqmsg.Message {
	t.Helper()
	rc, err := testBlob.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("取导出对象: %v", err)
	}
	defer func() { _ = rc.Close() }()
	gz, err := gzip.NewReader(rc)
	if err != nil {
		t.Fatalf("gzip: %v", err)
	}
	defer func() { _ = gz.Close() }()

	dec := json.NewDecoder(gz)
	var out []seqmsg.Message
	for {
		var r struct {
			Seq    int64  `json:"seq"`
			Sender int64  `json:"sender"`
			Kind   string `json:"kind"`
			Body   []byte `json:"body"`
			TS     int64  `json:"ts"`
		}
		err := dec.Decode(&r)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode: %v", err)
		}
		out = append(out, seqmsg.Message{Seq: r.Seq, Sender: r.Sender, Kind: r.Kind, Body: r.Body, Ts: r.TS})
	}
	return out
}

// BACKWARD:最多 limit 条,取最新的一段,并按 seq 升序交付。
func TestExportBackwardLimitAndMore(t *testing.T) {
	resetData(t)
	mustArchive(t, "g:30", 10)

	tasks := archive.NewTasks(testPool, archive.TasksConfig{})
	e := archive.NewExporter(testPool, testBlob, &fakeAccess{allow: true}, testCfg, quietLog)

	task, err := tasks.Create(context.Background(), archive.CreateRequest{
		ConvID: "g:30", UID: 1001, Direction: archive.DirBackward, MaxMsgs: 4,
	})
	if err != nil {
		t.Fatalf("建任务: %v", err)
	}
	runExport(t, e)
	got := waitTask(t, tasks, task.ID, 1001)
	if got.Status != archive.StatusReady {
		t.Fatalf("状态 = %d, err=%s", got.Status, got.Error)
	}
	if got.Rows != 4 || got.FirstSeq != 7 || got.LastSeq != 10 {
		t.Fatalf("区间不对: rows=%d first=%d last=%d", got.Rows, got.FirstSeq, got.LastSeq)
	}
	if !got.HasMoreCold {
		t.Fatal("还有更早的数据,has_more_cold 应为 true")
	}

	msgs := decodeExportMessages(t, got.ObjectKey)
	if len(msgs) != 4 {
		t.Fatalf("导出对象 %d 条", len(msgs))
	}
	for i, m := range msgs {
		if m.Seq != int64(7+i) {
			t.Fatalf("第 %d 条 seq=%d,期望升序 7..10", i, m.Seq)
		}
	}

	// 接着拉更早的一段,这次应该到底。
	task2, err := tasks.Create(context.Background(), archive.CreateRequest{
		ConvID: "g:30", UID: 1001, Direction: archive.DirBackward, AnchorSeq: 7, MaxMsgs: 100,
	})
	if err != nil {
		t.Fatalf("建任务 2: %v", err)
	}
	runExport(t, e)
	got2 := waitTask(t, tasks, task2.ID, 1001)
	if got2.Rows != 6 || got2.FirstSeq != 1 || got2.LastSeq != 6 {
		t.Fatalf("第二段不对: rows=%d first=%d last=%d", got2.Rows, got2.FirstSeq, got2.LastSeq)
	}
	if got2.HasMoreCold {
		t.Fatal("已经到底,has_more_cold 应为 false")
	}
}

func TestExportForward(t *testing.T) {
	resetData(t)
	mustArchive(t, "g:40", 8)

	tasks := archive.NewTasks(testPool, archive.TasksConfig{})
	e := archive.NewExporter(testPool, testBlob, &fakeAccess{allow: true}, testCfg, quietLog)

	task, err := tasks.Create(context.Background(), archive.CreateRequest{
		ConvID: "g:40", UID: 1001, Direction: archive.DirForward, AnchorSeq: 5, MaxMsgs: 100,
	})
	if err != nil {
		t.Fatalf("建任务: %v", err)
	}
	runExport(t, e)
	got := waitTask(t, tasks, task.ID, 1001)
	if got.Rows != 3 || got.FirstSeq != 6 || got.LastSeq != 8 {
		t.Fatalf("FORWARD 结果不对: rows=%d first=%d last=%d", got.Rows, got.FirstSeq, got.LastSeq)
	}
}

// 权限拒绝是终态:不重试、不生成对象。
func TestExportPermissionDenied(t *testing.T) {
	resetData(t)
	mustArchive(t, "g:50", 5)

	tasks := archive.NewTasks(testPool, archive.TasksConfig{})
	e := archive.NewExporter(testPool, testBlob, &fakeAccess{allow: false}, testCfg, quietLog)

	task, err := tasks.Create(context.Background(), archive.CreateRequest{
		ConvID: "g:50", UID: 1001, Direction: archive.DirBackward,
	})
	if err != nil {
		t.Fatalf("建任务: %v", err)
	}
	runExport(t, e)
	got := waitTask(t, tasks, task.ID, 1001)
	if got.Status != archive.StatusFailed || got.Error != "permission_denied" {
		t.Fatalf("期望 permission_denied,得到 status=%d err=%q", got.Status, got.Error)
	}
	if got.ObjectKey != "" {
		t.Fatal("权限拒绝却写了对象")
	}
}

// 去重:同参数 10 分钟内返回同一个任务,不重复消耗对象存储。
func TestExportDedup(t *testing.T) {
	need(t)
	resetData(t)
	tasks := archive.NewTasks(testPool, archive.TasksConfig{})
	req := archive.CreateRequest{ConvID: "g:60", UID: 1001, Direction: archive.DirBackward, MaxMsgs: 100}

	a, err := tasks.Create(context.Background(), req)
	if err != nil {
		t.Fatalf("第一次: %v", err)
	}
	b, err := tasks.Create(context.Background(), req)
	if err != nil {
		t.Fatalf("第二次: %v", err)
	}
	if a.ID != b.ID {
		t.Fatalf("去重失效:%s vs %s", a.ID, b.ID)
	}
}

// 任务归属:别人拿到 task_id 也读不到。
func TestTaskOwnership(t *testing.T) {
	need(t)
	resetData(t)
	tasks := archive.NewTasks(testPool, archive.TasksConfig{})
	tk, err := tasks.Create(context.Background(), archive.CreateRequest{
		ConvID: "g:70", UID: 1001, Direction: archive.DirBackward,
	})
	if err != nil {
		t.Fatalf("建任务: %v", err)
	}
	if _, err := tasks.Get(context.Background(), tk.ID, 2002); !errors.Is(err, archive.ErrTaskForbidden) {
		t.Fatalf("期望 ErrTaskForbidden,得到 %v", err)
	}
}

// ---- 保留期 ----

func TestPurgeRemovesObjectAndWritesFloor(t *testing.T) {
	resetData(t)
	mustArchive(t, "g:80", 3)

	var key string
	var toSeq int64
	if err := testPool.QueryRow(context.Background(),
		`SELECT object_key, to_seq FROM conv_msg_cold_index WHERE conv_id='g:80'`).Scan(&key, &toSeq); err != nil {
		t.Fatalf("取索引: %v", err)
	}

	// 保留期设成 1 毫秒,下一轮就把刚归档的对象判为过期。
	w := archive.NewWriter(testPool, testBlob, archive.Config{
		HotWindow: testCfg.HotWindow, Retention: time.Millisecond,
		BatchConvs: testCfg.BatchConvs,
	}, quietLog)
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("purge: %v", err)
	}
	if coldObjects(t, "g:80") != 0 {
		t.Fatal("索引行没删")
	}
	if _, err := testBlob.Stat(context.Background(), key); !errors.Is(err, archive.ErrNotFound) {
		t.Fatalf("对象还在: %v", err)
	}
	var floor int64
	if err := testPool.QueryRow(context.Background(),
		`SELECT purged_before_seq FROM conv_msg_cold_floor WHERE conv_id='g:80'`).Scan(&floor); err != nil {
		t.Fatalf("floor 没写: %v", err)
	}
	if floor != toSeq {
		t.Fatalf("floor = %d, want %d", floor, toSeq)
	}
}

// ---- 冷区状态判定 ----

func TestIndexOlder(t *testing.T) {
	resetData(t)
	idx := archive.NewIndex(testPool)
	ctx := context.Background()

	// 空库:什么都没有。
	if st, err := idx.Older(ctx, "g:90", 100); err != nil || st != archive.OlderNone {
		t.Fatalf("空库 = %v / %v", st, err)
	}

	// 归档一段 [1..10],锚点 11 时更早的那段在冷区。
	mustArchive(t, "g:90", 10)
	if st, _ := idx.Older(ctx, "g:90", 11); st != archive.OlderArchived {
		t.Fatalf("锚点 11 应当是 archived,得到 %v", st)
	}

	// 锚点 1 时没有比它更早的:冷对象的 from_seq 是 1,不满足 < 1。
	if st, _ := idx.Older(ctx, "g:90", 1); st != archive.OlderNone {
		t.Fatalf("锚点 1 应当是 none,得到 %v", st)
	}

	// 锚点 0 的语义是「从最新开始」,不应该被当成「比 0 更早」。
	if st, _ := idx.Older(ctx, "g:90", 0); st != archive.OlderNone {
		t.Fatalf("锚点 0 应当是 none,得到 %v", st)
	}
}

// 保留期过后的会话:对象被删、floor 留下,此时应当回 expired 而不是
// none —— 用户要看到的是「历史已过期」,不是「到底了」。
func TestIndexOlderExpired(t *testing.T) {
	resetData(t)
	mustArchive(t, "g:91", 5)

	w := archive.NewWriter(testPool, testBlob, archive.Config{
		HotWindow: testCfg.HotWindow, Retention: time.Millisecond,
		BatchConvs: testCfg.BatchConvs,
	}, quietLog)
	if _, err := w.RunOnce(context.Background()); err != nil {
		t.Fatalf("purge: %v", err)
	}

	st, err := archive.NewIndex(testPool).Older(context.Background(), "g:91", 100)
	if err != nil {
		t.Fatalf("older: %v", err)
	}
	if st != archive.OlderExpired {
		t.Fatalf("purge 之后应当是 expired,得到 %v", st)
	}
}

// TestArchiveStreamsMultipleChunks 验证 AR-01:行数超过 ChunkRows 时,
// 分块读取必须把所有块写进同一个对象,且顺序/内容与全量读一致。
func TestArchiveStreamsMultipleChunks(t *testing.T) {
	resetData(t)
	old := sealedMonth()
	seed(t, "g:big", 1, 25, old) // 25 行
	cfg := testCfg
	cfg.ChunkRows = 7 // 7+7+7+4 = 4 块
	w := archive.NewWriter(testPool, testBlob, cfg, quietLog)

	st, err := w.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if st.Convs != 1 || st.Rows != 25 {
		t.Fatalf("统计不对: %+v", st)
	}
	if hotRows(t, "g:big") != 0 {
		t.Fatalf("分块归档后热行没删干净: %d", hotRows(t, "g:big"))
	}
	if coldObjects(t, "g:big") != 1 {
		t.Fatalf("应只有 1 个对象,实际 %d", coldObjects(t, "g:big"))
	}

	var key string
	if err := testPool.QueryRow(context.Background(),
		`SELECT object_key FROM conv_msg_cold_index WHERE conv_id='g:big'`).Scan(&key); err != nil {
		t.Fatalf("取 key: %v", err)
	}
	msgs := readColdMessages(t, key)
	if len(msgs) != 25 {
		t.Fatalf("对象内容 %d 条, want 25", len(msgs))
	}
	for i, m := range msgs {
		if m.Seq != int64(i+1) {
			t.Fatalf("第 %d 条 seq = %d, want %d(分块顺序错)", i, m.Seq, i+1)
		}
	}
}

// TestArchiveSkipsOversizedObject 验证 AR-01 的单对象上限:超过上限的
// conv-month 被跳过并计数,热行保留(不能删——删了就真丢了)。
func TestArchiveSkipsOversizedObject(t *testing.T) {
	resetData(t)
	old := sealedMonth()
	seed(t, "g:huge", 1, 5, old)
	cfg := testCfg
	cfg.MaxObjectBytes = 10 // 极小:压缩后必超
	w := archive.NewWriter(testPool, testBlob, cfg, quietLog)

	st, err := w.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	if st.Skipped != 1 || st.Convs != 0 || st.Objects != 0 {
		t.Fatalf("统计不对(应跳过 1 个会话): %+v", st)
	}
	if hotRows(t, "g:huge") != 5 {
		t.Fatalf("跳过后热行必须保留,实际 %d", hotRows(t, "g:huge"))
	}
}

// TestCreateExportDedupConcurrent 验证 AR-03:并发创建等价导出任务只产生
// 一条(唯一索引 + 冲突回查)。原实现是 findRecent 查询后 INSERT 的 TOCTOU,
// 并发重试会各建一条,重复计算并互相覆盖 token。
func TestCreateExportDedupConcurrent(t *testing.T) {
	resetData(t)
	ctx := context.Background()
	tasks := archive.NewTasks(testPool, archive.TasksConfig{})

	req := archive.CreateRequest{ConvID: "g:dedup", UID: 7001, Direction: archive.DirBackward, AnchorSeq: 100, MaxMsgs: 10}
	const n = 8
	ids := make([]string, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			tk, err := tasks.Create(ctx, req)
			ids[i], errs[i] = tk.ID, err
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
	}
	for i := 1; i < n; i++ {
		if ids[i] != ids[0] {
			t.Fatalf("ids[%d]=%s != ids[0]=%s(并发创建必须收敛到同一条任务)", i, ids[i], ids[0])
		}
	}
	var rows int
	if err := testPool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg_cold_export WHERE conv_id='g:dedup'`).Scan(&rows); err != nil {
		t.Fatalf("count: %v", err)
	}
	if rows != 1 {
		t.Fatalf("export rows = %d, want 1(唯一索引应挡住重复)", rows)
	}
}

// TestCreateExportQuota 验证 AR-03 的 per-uid 配额:进行中任务达到上限后
// 返回 ErrQuotaExceeded,而不是无限建任务把对象存储写满。
func TestCreateExportQuota(t *testing.T) {
	resetData(t)
	ctx := context.Background()
	tasks := archive.NewTasks(testPool, archive.TasksConfig{})

	for i := 0; i < 20; i++ {
		if _, err := tasks.Create(ctx, archive.CreateRequest{
			ConvID: "g:quota", UID: 7002, Direction: archive.DirBackward,
			AnchorSeq: int64(1000 + i), MaxMsgs: 10, // 不同锚点:不触发去重
		}); err != nil {
			t.Fatalf("create %d: %v", i, err)
		}
	}
	_, err := tasks.Create(ctx, archive.CreateRequest{
		ConvID: "g:quota", UID: 7002, Direction: archive.DirBackward, AnchorSeq: 9999, MaxMsgs: 10,
	})
	if !errors.Is(err, archive.ErrQuotaExceeded) {
		t.Fatalf("err = %v, want ErrQuotaExceeded", err)
	}
}
