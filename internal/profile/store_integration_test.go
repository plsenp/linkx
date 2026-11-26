package profile_test

// 集成测试:upsert 的覆盖语义、批内重复 uid、批量读的截断与未知 uid。
//
// 与 internal/conv / internal/store 的集成测试同一模式:没有 PG_TEST_DSN
// 时跳过,所以 `go test ./...` 在没有数据库的机器上也能通过。
//
//	PG_TEST_DSN='postgres://postgres:postgres@127.0.0.1:55432/linkx?sslmode=disable' \
//	  go test ./internal/profile/ -run TestStore -v
//
// 用独立 schema:这个测试会 DROP/CREATE user_profile,而 `go test ./...`
// 让不同包并行跑同一个库,直接操作 public 会和别的包互相踩(见 internal/read
// 集成测试对 deadlock 的说明)。

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/internal/profile"
)

const (
	testSchema = "linkx_profile_test"
	schemaDDL  = "../../migrations/0013_user_profile.sql"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_TEST_DSN")
	if dsn == "" {
		t.Skip("PG_TEST_DSN 未设置,跳过 profile 集成测试")
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = testSchema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	resetSchema(t, pool)
	return pool
}

func resetSchema(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()

	cfg := pool.Config().ConnConfig.Copy()
	// 简单协议:一个 Exec 里跑多条语句。migration 与 DROP 都靠它。
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect (simple protocol): %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	// schema 名全限定,不依赖 search_path —— 第一条语句必须在 schema
	// 还不存在时也能跑。
	if _, err := conn.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+testSchema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	// 先删再建:CREATE TABLE IF NOT EXISTS 会跳过已存在的表,表结构改动
	// 就测不出来。
	if _, err := conn.Exec(ctx, `DROP TABLE IF EXISTS user_profile CASCADE`); err != nil {
		t.Fatalf("drop: %v", err)
	}
	b, err := os.ReadFile(schemaDDL)
	if err != nil {
		t.Fatalf("read %s: %v", schemaDDL, err)
	}
	if _, err := conn.Exec(ctx, string(b)); err != nil {
		t.Fatalf("exec %s: %v\n%s", schemaDDL, err, b)
	}
}

// upsert 返回 n,失败直接终止;大多数用例只需要 n 做断言。
func upsert(t *testing.T, st *profile.Store, ps ...profile.Profile) int {
	t.Helper()
	n, err := st.UpsertProfiles(context.Background(), ps)
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	return n
}

func batchGet(t *testing.T, st *profile.Store, uids ...int64) []profile.Profile {
	t.Helper()
	ps, err := st.BatchGetProfiles(context.Background(), uids)
	if err != nil {
		t.Fatalf("batch get: %v", err)
	}
	return ps
}

// upsert 的两种语义:不存在的 uid 插入,已存在的 uid 覆盖;updated_ms
// 由 Store 填,不采用调用方传的值。
func TestStoreUpsertInsertsAndOverwrites(t *testing.T) {
	st := profile.NewStore(testPool(t))
	ctx := context.Background()

	// 故意传一个假的 updated_ms:它必须被忽略(服务端时间才可信)。
	before := time.Now().UnixMilli()
	n, err := st.UpsertProfiles(ctx, []profile.Profile{
		{UID: 1001, Name: "张三", Avatar: "https://cdn.example/a.png", UpdatedMS: 1},
		{UID: 1002, Name: "李四"},
	})
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if n != 2 {
		t.Fatalf("upserted = %d, want 2", n)
	}

	got := batchGet(t, st, 1001, 1002)
	if len(got) != 2 {
		t.Fatalf("batch get 返回 %d 行, want 2", len(got))
	}
	// 顺序按 uid 升序,与请求顺序无关。
	if got[0].UID != 1001 || got[0].Name != "张三" || got[0].Avatar != "https://cdn.example/a.png" {
		t.Fatalf("1001 = %+v", got[0])
	}
	if got[1].UID != 1002 || got[1].Name != "李四" || got[1].Avatar != "" {
		t.Fatalf("1002 = %+v", got[1])
	}
	if got[0].UpdatedMS <= 1 {
		t.Fatalf("updated_ms = %d,调用方传来的 1 被采用了", got[0].UpdatedMS)
	}
	if got[0].UpdatedMS < before || got[0].UpdatedMS > time.Now().UnixMilli() {
		t.Fatalf("updated_ms = %d,不在本次调用的时间窗口内", got[0].UpdatedMS)
	}

	// 覆盖:改名、清空头像。行数不变,updated_ms 只前进不后退。
	first := got[0].UpdatedMS
	time.Sleep(2 * time.Millisecond) // 让 updated_ms 至少差 1ms,断言才有区分度
	if n := upsert(t, st, profile.Profile{UID: 1001, Name: "张三丰", Avatar: ""}); n != 1 {
		t.Fatalf("覆盖后 upserted = %d, want 1", n)
	}
	got = batchGet(t, st, 1001)
	if len(got) != 1 {
		t.Fatalf("覆盖后行数 = %d, want 1", len(got))
	}
	if got[0].Name != "张三丰" || got[0].Avatar != "" {
		t.Fatalf("覆盖后 = %+v", got[0])
	}
	if got[0].UpdatedMS < first {
		t.Fatalf("updated_ms 后退了: %d → %d", first, got[0].UpdatedMS)
	}
}

// 同一批里 uid 重复是真实输入(业务方按"变更事件"拼批,一个人可能有多条事件)。
// PostgreSQL 不允许一条 INSERT 影响同一行两次,Store 必须先去重;
// 语义是后写覆盖。
func TestStoreUpsertDuplicateUIDLastWins(t *testing.T) {
	st := profile.NewStore(testPool(t))

	n := upsert(t, st,
		profile.Profile{UID: 7, Name: "第一次", Avatar: "v1"},
		profile.Profile{UID: 8, Name: "别人"},
		profile.Profile{UID: 7, Name: "第二次", Avatar: "v2"},
	)
	if n != 2 {
		t.Fatalf("upserted = %d, want 2(去重后只有两个 uid)", n)
	}
	got := batchGet(t, st, 7, 8)
	if len(got) != 2 {
		t.Fatalf("batch get 返回 %d 行, want 2", len(got))
	}
	if got[0].UID != 7 || got[0].Name != "第二次" || got[0].Avatar != "v2" {
		t.Fatalf("重复 uid 保留了先出现的值: %+v", got[0])
	}
}

// 超过 upsertBatchSize 的批次要能完整写入:分批只影响往返次数,不能丢行。
func TestStoreUpsertLargeBatch(t *testing.T) {
	pool := testPool(t)
	st := profile.NewStore(pool)

	const total = 2*500 + 123 // 跨三个分片,同时验证最后一片不足 500 的情况
	ps := make([]profile.Profile, 0, total)
	for i := int64(1); i <= total; i++ {
		ps = append(ps, profile.Profile{UID: i, Name: "user-" + strconv.FormatInt(i, 10)})
	}
	if n := upsert(t, st, ps...); n != total {
		t.Fatalf("upserted = %d, want %d", n, total)
	}
	var count int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM user_profile`).Scan(&count); err != nil {
		t.Fatalf("count: %v", err)
	}
	if count != total {
		t.Fatalf("表里 %d 行, want %d", count, total)
	}
}

// 一次查超过 200 个 uid 时截断,且保留前 200 个:调用方按顺序分批传,
// 保留前缀才能保证翻页不漏。
func TestStoreBatchGetTruncates(t *testing.T) {
	st := profile.NewStore(testPool(t))

	const extra = 50
	total := profile.MaxBatchGetUIDs + extra
	ps := make([]profile.Profile, 0, total)
	uids := make([]int64, 0, total)
	for i := int64(1); i <= int64(total); i++ {
		ps = append(ps, profile.Profile{UID: i, Name: "n"})
		uids = append(uids, i)
	}
	upsert(t, st, ps...)

	got := batchGet(t, st, uids...)
	if len(got) != profile.MaxBatchGetUIDs {
		t.Fatalf("返回 %d 行, want %d(截断)", len(got), profile.MaxBatchGetUIDs)
	}
	for i, p := range got {
		if p.UID != int64(i+1) {
			t.Fatalf("第 %d 行 uid = %d, want %d(截断必须保留前 N 个)", i, p.UID, i+1)
		}
	}
}

// 未知 uid 不返回:客户端应显示 "uid:1001" 兜底,而不是把缺失当错误。
func TestStoreBatchGetUnknownUIDOmitted(t *testing.T) {
	st := profile.NewStore(testPool(t))
	upsert(t, st, profile.Profile{UID: 1001, Name: "张三"})

	got := batchGet(t, st, 1001, 9999, 0)
	if len(got) != 1 || got[0].UID != 1001 {
		t.Fatalf("结果 = %+v, want 只有 1001", got)
	}
}

// 空输入不是错误:同步任务的最后一页、客户端还没攒够 uid 时都会传空。
func TestStoreEmptyInputs(t *testing.T) {
	st := profile.NewStore(testPool(t))

	n, err := st.UpsertProfiles(context.Background(), nil)
	if err != nil || n != 0 {
		t.Fatalf("空 upsert = (%d, %v), want (0, nil)", n, err)
	}
	got, err := st.BatchGetProfiles(context.Background(), nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("空 batch get = (%v, %v), want (nil, nil)", got, err)
	}
}
