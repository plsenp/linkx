package store_test

// 集成测试:批量写入的幂等、范围查询、分片边界。
// 没有 PG_TEST_DSN 时跳过。

import (
	"context"
	"math"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/internal/store"
)

const schemaDDL = "../../migrations/0006_msg.sql"

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_TEST_DSN")
	if dsn == "" {
		t.Skip("PG_TEST_DSN 未设置,跳过 store 集成测试")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	return pool
}

func resetSchema(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()

	cfg := pool.Config().ConnConfig.Copy()
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect (simple protocol): %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	// 先删表再建:CREATE TABLE IF NOT EXISTS 会跳过已存在的表,
	// 表结构改动(加列、加约束)就测不出来。
	if _, err := conn.Exec(ctx, "DROP TABLE IF EXISTS conv_msg CASCADE"); err != nil {
		t.Fatalf("drop: %v", err)
	}
	b, err := os.ReadFile(schemaDDL)
	if err != nil {
		t.Fatalf("read %s: %v", schemaDDL, err)
	}
	if _, err := conn.Exec(ctx, string(b)); err != nil {
		t.Fatalf("exec schema: %v\n%s", err, b)
	}
}

func msg(conv string, seq int64, sender int64) store.Message {
	return store.Message{
		Conv:      conv,
		Seq:       seq,
		Sender:    sender,
		Body:      []byte("hello"),
		Ts:        1_700_000_000_000 + seq,
		RawOffset: seq * 10,
	}
}

func TestInsertAndLoad(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	resetSchema(t, pool)
	st := store.New(pool)

	batch := []store.Message{
		msg("g:1", 1, 1001),
		msg("g:1", 2, 1002),
		msg("g:1", 3, 1001),
		msg("g:2", 1, 2001),
	}
	n, err := st.Insert(ctx, batch)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if n != 4 {
		t.Fatalf("inserted %d, want 4", n)
	}

	// 倒序:最新在前。客户端打开会话先看最新的。
	got, err := st.LoadRange(ctx, "g:1", math.MaxInt64, 10)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("loaded %d, want 3", len(got))
	}
	if got[0].Seq != 3 || got[2].Seq != 1 {
		t.Fatalf("order = %d..%d, want 3..1", got[0].Seq, got[2].Seq)
	}
	if got[1].Sender != 1002 {
		t.Fatalf("sender = %d, want 1002", got[1].Sender)
	}

	// 分页:beforeSeq 是排他的。
	page, err := st.LoadRange(ctx, "g:1", 3, 2)
	if err != nil {
		t.Fatalf("page: %v", err)
	}
	if len(page) != 2 || page[0].Seq != 2 || page[1].Seq != 1 {
		t.Fatalf("page = %+v", page)
	}

	if n, err := st.MaxSeq(ctx, "g:1"); err != nil || n != 3 {
		t.Fatalf("max seq = %d, err=%v", n, err)
	}
	if n, err := st.MaxSeq(ctx, "g:none"); err != nil || n != 0 {
		t.Fatalf("empty conv max seq = %d, err=%v", n, err)
	}
}

// 重复消费是常态(offset 提交失败、rebalance),必须幂等。
func TestInsertIsIdempotent(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	resetSchema(t, pool)
	st := store.New(pool)

	batch := []store.Message{msg("g:1", 1, 1), msg("g:1", 2, 2)}
	if n, err := st.Insert(ctx, batch); err != nil || n != 2 {
		t.Fatalf("first insert: n=%d err=%v", n, err)
	}

	// 原样重放:一行都不该写进去。
	n, err := st.Insert(ctx, batch)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if n != 0 {
		t.Fatalf("replay wrote %d rows, want 0 (duplicates must be reported, not silently counted as stored)", n)
	}

	// 混合:一条新的 + 两条旧的 → 只写一条。
	mixed := []store.Message{msg("g:1", 2, 2), msg("g:1", 3, 3), msg("g:1", 1, 1)}
	n, err = st.Insert(ctx, mixed)
	if err != nil {
		t.Fatalf("mixed: %v", err)
	}
	if n != 1 {
		t.Fatalf("mixed wrote %d, want 1", n)
	}
	if max, _ := st.MaxSeq(ctx, "g:1"); max != 3 {
		t.Fatalf("max seq = %d, want 3", max)
	}
}

// 超过 insertBatchSize 时要分片,且分片之间不能互相影响。
func TestInsertAcrossChunks(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	resetSchema(t, pool)
	st := store.New(pool)

	// 1200 条 = 三个分片(500/500/200)。
	const total = 1200
	batch := make([]store.Message, total)
	for i := range batch {
		batch[i] = msg("g:big", int64(i+1), 1)
	}
	n, err := st.Insert(ctx, batch)
	if err != nil {
		t.Fatalf("insert: %v", err)
	}
	if n != total {
		t.Fatalf("inserted %d, want %d", n, total)
	}
	if max, _ := st.MaxSeq(ctx, "g:big"); max != total {
		t.Fatalf("max seq = %d, want %d", max, total)
	}
}

// 事件消息与用户消息共存,靠 kind 区分。store 不解析 body,
// 但必须原样存下来 —— 客户端要靠它渲染「X 退群」。
func TestKindIsPreserved(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	resetSchema(t, pool)
	st := store.New(pool)

	evtPayload := []byte{0x08, 0x03} // 任意字节,store 不解释
	batch := []store.Message{
		{Conv: "g:1", Seq: 1, Sender: 1001, Kind: "conv_event", Body: evtPayload, Ts: 1, RawOffset: 0},
		{Conv: "g:1", Seq: 2, Sender: 1001, Body: []byte("hi"), Ts: 2, RawOffset: 1},
	}
	if _, err := st.Insert(ctx, batch); err != nil {
		t.Fatalf("insert: %v", err)
	}

	got, err := st.LoadRange(ctx, "g:1", math.MaxInt64, 10)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("loaded %d", len(got))
	}
	// 倒序:got[0] 是 seq 2(用户消息),got[1] 是 seq 1(事件)。
	if got[1].Kind != "conv_event" {
		t.Fatalf("event kind = %q", got[1].Kind)
	}
	if got[0].Kind != "" {
		t.Fatalf("user message kind = %q, want empty", got[0].Kind)
	}
	if string(got[1].Body) != string(evtPayload) {
		t.Fatal("event body was not preserved verbatim")
	}
}

// LoadTarget 把「这一行不存在」表达成 (false, nil) 而不是 error。
//
// 撤回路径依赖这一点:a 发送 ack 只表示 seq 已分配,落库是另一个消费者。
// 把「还没落库」也做成 error,调用方只能靠猜,猜错的后果是「刚发出去就
// 想撤」被判成「消息不存在」。
func TestLoadTargetMissingIsNotAnError(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	resetSchema(t, pool)
	st := store.New(pool)

	if _, err := st.Insert(ctx, []store.Message{msg("g:1", 1, 1001)}); err != nil {
		t.Fatalf("insert: %v", err)
	}

	got, ok, err := st.LoadTarget(ctx, "g:1", 1)
	if err != nil || !ok {
		t.Fatalf("load existing: ok=%v err=%v", ok, err)
	}
	if got.Sender != 1001 || got.Seq != 1 {
		t.Fatalf("target = %+v", got)
	}

	_, ok, err = st.LoadTarget(ctx, "g:1", 2)
	if err != nil {
		t.Fatalf("missing row must not be an error: %v", err)
	}
	if ok {
		t.Fatal("missing row reported as found")
	}

	// 不存在的会话同样只是「没有」,不是故障。
	if _, ok, err = st.LoadTarget(ctx, "g:none", 1); err != nil || ok {
		t.Fatalf("unknown conv: ok=%v err=%v", ok, err)
	}
}

// seq 是会话内序号,不同会话可以有相同的 seq。
// 主键是 (conv_id, seq) 而不是 seq —— 这条验证它。
func TestSeqIsScopedToConv(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t)
	resetSchema(t, pool)
	st := store.New(pool)

	batch := []store.Message{
		msg("g:1", 1, 1), msg("g:2", 1, 2), msg("g:3", 1, 3),
	}
	if n, err := st.Insert(ctx, batch); err != nil || n != 3 {
		t.Fatalf("insert: n=%d err=%v", n, err)
	}
	for _, c := range []string{"g:1", "g:2", "g:3"} {
		if max, _ := st.MaxSeq(ctx, c); max != 1 {
			t.Fatalf("%s max seq = %d", c, max)
		}
	}
}

func TestInsertEmpty(t *testing.T) {
	pool := testPool(t)
	resetSchema(t, pool)
	st := store.New(pool)

	if n, err := st.Insert(context.Background(), nil); err != nil || n != 0 {
		t.Fatalf("empty insert: n=%d err=%v", n, err)
	}
}
