package pgstore

// 集成测试:需要一个可写的 PostgreSQL。没有配置 PG_TEST_DSN 时跳过,
// 所以 `go test ./...` 在没有数据库的机器上也能过。
//
//	PG_TEST_DSN='postgres://postgres:test@127.0.0.1:55432/linkx' \
//	  go test ./sequencer/adapter/pgstore/ -run TestStore -v
//
// 测试会执行 migrations 并清空三张表,只能指向专用库。

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	seq "github.com/plsenp/linkx/sequencer"
)

const (
	schemaDDL  = "../../../migrations/0001_init.sql"
	schemaSeed = "../../../migrations/0002_seed_partitions.sql"
)

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_TEST_DSN")
	if dsn == "" {
		t.Skip("PG_TEST_DSN 未设置,跳过 pgstore 集成测试")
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

// resetSchema 建表、清空、重新 seed。多语句 DDL 需要 simple protocol:
// pgx 默认的 extended protocol 一次只接受一条语句。
func resetSchema(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()

	cfg := pool.Config().ConnConfig.Copy()
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect (simple protocol): %v", err)
	}
	defer conn.Close(ctx)

	exec := func(sql string) {
		if _, err := conn.Exec(ctx, sql); err != nil {
			t.Fatalf("exec: %v\n%s", err, sql)
		}
	}
	for _, f := range []string{schemaDDL} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		exec(string(b))
	}
	// 清空并重置,让用例之间互不影响。
	exec("TRUNCATE seq_dedup_seg, conv_seq, seq_ckpt")
	b, err := os.ReadFile(schemaSeed)
	if err != nil {
		t.Fatalf("read %s: %v", schemaSeed, err)
	}
	exec(string(b))
}

func TestStoreSnapshotFenceAndPrune(t *testing.T) {
	pool := testPool(t)
	resetSchema(t, pool)
	ctx := context.Background()
	st := New(pool)

	// 1. 首次接管:epoch 从 0 变 1,检查点为零值。
	c1, err := st.Claim(ctx, 0)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	if c1.Epoch != 1 || c1.RawOffset != 0 || c1.RawTs != 0 {
		t.Fatalf("first claim = %+v, want epoch 1 offset 0 ts 0", c1)
	}

	// 2. 空表读会话:必须返回空 map,不是 nil 也不是报错。
	got, err := st.LoadConvSeq(ctx, []string{"a", "b"})
	if err != nil {
		t.Fatalf("load conv seq (empty): %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("empty conv_seq returned %v", got)
	}

	// 3. 快照:检查点 + 会话 + 去重段。
	seg := make([]byte, 32)
	seg[0] = 0xAA
	err = st.Snapshot(ctx, seq.Snapshot{
		Partition: 0, Epoch: 1, RawOffset: 5, RawTs: 1000,
		Convs:     []seq.ConvSeq{{ID: "a", Last: 3}, {ID: "b", Last: 1}},
		DedupSeg:  seg, DedupMaxTs: 1000, PruneBefore: 0,
	})
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}

	got, err = st.LoadConvSeq(ctx, []string{"a", "b", "c"})
	if err != nil {
		t.Fatalf("load conv seq: %v", err)
	}
	if got["a"] != 3 || got["b"] != 1 {
		t.Fatalf("conv_seq = %v, want a=3 b=1", got)
	}
	if _, ok := got["c"]; ok {
		t.Fatalf("missing conv must be absent, got c=%d", got["c"])
	}

	segs, err := st.LoadDedupSegs(ctx, 0, 0)
	if err != nil {
		t.Fatalf("load dedup segs: %v", err)
	}
	if len(segs) != 1 || len(segs[0]) != 32 {
		t.Fatalf("dedup segs = %d segs, want 1 of 32 bytes", len(segs))
	}

	// 4. 新 owner 接管:epoch 前进,检查点是上一次快照的值。
	c2, err := st.Claim(ctx, 0)
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if c2.Epoch != 2 || c2.RawOffset != 5 || c2.RawTs != 1000 {
		t.Fatalf("second claim = %+v, want epoch 2 offset 5 ts 1000", c2)
	}

	// 5. 旧 owner 的快照必须被 epoch 栅栏拒绝,且什么都没写。
	err = st.Snapshot(ctx, seq.Snapshot{Partition: 0, Epoch: 1, RawOffset: 9, RawTs: 2000})
	if !errors.Is(err, seq.ErrFenced) {
		t.Fatalf("stale epoch snapshot = %v, want ErrFenced", err)
	}
	segs, err = st.LoadDedupSegs(ctx, 0, 0)
	if err != nil {
		t.Fatalf("load dedup segs after fenced: %v", err)
	}
	if len(segs) != 1 {
		t.Fatalf("fenced snapshot wrote something: %d segs", len(segs))
	}

	// 6. 同一 epoch 内 offset 不前进的重试必须接受(幂等)。
	if err := st.Snapshot(ctx, seq.Snapshot{
		Partition: 0, Epoch: 2, RawOffset: 5, RawTs: 1000,
	}); err != nil {
		t.Fatalf("idempotent snapshot: %v", err)
	}

	// 7. prune:max_ts 早于窗口的段被删掉。
	if err := st.Snapshot(ctx, seq.Snapshot{
		Partition: 0, Epoch: 2, RawOffset: 9, RawTs: 2000, PruneBefore: 1500,
	}); err != nil {
		t.Fatalf("prune snapshot: %v", err)
	}
	segs, err = st.LoadDedupSegs(ctx, 0, 0)
	if err != nil {
		t.Fatalf("load dedup segs after prune: %v", err)
	}
	if len(segs) != 0 {
		t.Fatalf("prune left %d segments, want 0", len(segs))
	}

	// 8. 未 seed 的分区必须明确报错,而不是返回零值。
	if _, err := st.Claim(ctx, 63); err != nil {
		t.Fatalf("claim seeded partition 63: %v", err)
	}
	if _, err := st.Claim(ctx, 999); err == nil {
		t.Fatal("claim on unseeded partition must fail")
	}
}

func TestStoreDedupSegsWindowFilter(t *testing.T) {
	pool := testPool(t)
	resetSchema(t, pool)
	ctx := context.Background()
	st := New(pool)

	c, err := st.Claim(ctx, 0)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	mk := func(b byte) []byte {
		s := make([]byte, 32)
		s[0] = b
		return s
	}
	// 两个段:max_ts 分别是 100 和 900。
	for i, maxTs := range []int64{100, 900} {
		if err := st.Snapshot(ctx, seq.Snapshot{
			Partition: 0, Epoch: c.Epoch,
			RawOffset: int64(i + 1), RawTs: maxTs,
			DedupSeg: mk(byte(i)), DedupMaxTs: maxTs,
			// 不 prune:验证过滤而不是删除。
			PruneBefore: 0,
		}); err != nil {
			t.Fatalf("snapshot %d: %v", i, err)
		}
	}

	// since=500 只应命中第二个段。这是 LoadDedupSegs 的 where 条件,
	// 也是 dedup 窗口下界的依据。
	segs, err := st.LoadDedupSegs(ctx, 0, 500)
	if err != nil {
		t.Fatalf("load dedup segs: %v", err)
	}
	if len(segs) != 1 || segs[0][0] != 1 {
		t.Fatalf("since=500 returned %d segs (first byte %v), want only the max_ts=900 one",
			len(segs), segs)
	}

	all, err := st.LoadDedupSegs(ctx, 0, 0)
	if err != nil {
		t.Fatalf("load all: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("since=0 returned %d segs, want 2", len(all))
	}
}
