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
	seq "github.com/plsenp/linkx/internal/sequencer"
)

const (
	schemaDDL              = "../../../../migrations/0001_init.sql"
	schemaSeed             = "../../../../migrations/0002_seed_partitions.sql"
	schemaConvSeqPartition = "../../../../migrations/0010_conv_seq_partition.sql"
	schemaEvtDedup         = "../../../../migrations/0011_seq_evt_dedup.sql"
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
	for _, f := range []string{schemaDDL, schemaConvSeqPartition, schemaEvtDedup} {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		exec(string(b))
	}
	// 清空并重置,让用例之间互不影响。
	exec("TRUNCATE seq_dedup_seg, conv_seq, seq_ckpt, seq_evt_dedup")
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
		Convs:    []seq.ConvSeq{{ID: "a", Last: 3}, {ID: "b", Last: 1}},
		DedupSeg: seg, DedupMaxTs: 1000, PruneBefore: 0,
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

// 同一个 conv 的 seq 只能由一个 raw 分区写。这个用例钉住 0010 的围栏:
// 另一个分区来写同一个 conv 必须报 ErrConvSeqConflict,而不是静默覆盖。
func TestStoreSnapshotRejectsConvSeqFromAnotherPartition(t *testing.T) {
	pool := testPool(t)
	resetSchema(t, pool)
	st := New(pool)
	ctx := context.Background()

	c0, err := st.Claim(ctx, 0)
	if err != nil {
		t.Fatalf("claim 0: %v", err)
	}
	c1, err := st.Claim(ctx, 1)
	if err != nil {
		t.Fatalf("claim 1: %v", err)
	}

	snap := func(part int32, epoch, rawOff int64, last int64) seq.Snapshot {
		return seq.Snapshot{
			Partition: part, Epoch: epoch, RawOffset: rawOff, RawTs: rawOff * 1000,
			Convs: []seq.ConvSeq{{ID: "g:conflict", Last: last}},
		}
	}

	if err := st.Snapshot(ctx, snap(0, c0.Epoch, 1, 1)); err != nil {
		t.Fatalf("first snapshot: %v", err)
	}

	// 分区 1 来写同一个 conv:模拟分区映射漂移(改分区数/换 partitioner)。
	err = st.Snapshot(ctx, snap(1, c1.Epoch, 1, 2))
	if !errors.Is(err, seq.ErrConvSeqConflict) {
		t.Fatalf("cross-partition snapshot err = %v, want ErrConvSeqConflict", err)
	}

	// 冲突事务整体回滚:检查点不能被推进。
	ck, err := st.Claim(ctx, 1)
	if err != nil {
		t.Fatalf("re-claim 1: %v", err)
	}
	if ck.RawOffset != 0 {
		t.Fatalf("partition 1 checkpoint advanced to %d after a rejected snapshot", ck.RawOffset)
	}

	// 同一分区内 last_seq 回退同样必须被拒绝:那说明本实例的内存状态比库旧。
	err = st.Snapshot(ctx, snap(0, c0.Epoch, 1, 1))
	if err != nil {
		t.Fatalf("same-value snapshot should be idempotent: %v", err)
	}
	err = st.Snapshot(ctx, snap(0, c0.Epoch, 2, 0))
	if !errors.Is(err, seq.ErrConvSeqConflict) {
		t.Fatalf("regressing snapshot err = %v, want ErrConvSeqConflict", err)
	}
}

// 非用户记录的持久去重:写入、批量读回、保留期清理、以及 ON CONFLICT 不复写。
func TestStoreEventDedupPersistLoadAndPrune(t *testing.T) {
	pool := testPool(t)
	resetSchema(t, pool)
	st := New(pool)
	ctx := context.Background()

	claim, err := st.Claim(ctx, 0)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}

	key := seq.EventKey{0x01, 0x02, 0x03}
	other := seq.EventKey{0x09, 0x08, 0x07}
	snap := func(rawOff, rawTs, pruneBefore int64, events []seq.EventDedup) seq.Snapshot {
		return seq.Snapshot{
			Partition: 0, Epoch: claim.Epoch,
			RawOffset: rawOff, RawTs: rawTs,
			EvtPruneBefore: pruneBefore,
			EventDedup:     events,
		}
	}

	if err := st.Snapshot(ctx, snap(1, 1000, 500,
		[]seq.EventDedup{{Key: key, Seq: 7, Ts: 1000}})); err != nil {
		t.Fatalf("snapshot 1: %v", err)
	}

	got, err := st.LoadEventDedup(ctx, []seq.EventKey{key, other})
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if got[key] != 7 {
		t.Fatalf("key seq = %d, want 7", got[key])
	}
	if _, ok := got[other]; ok {
		t.Fatal("unknown key returned")
	}

	// 同一 key 再写一个不同的 seq:ON CONFLICT DO NOTHING,保留最早的值。
	//
	// 这一轮不能带 prune:prune 与 insert 在同一个快照事务里执行,若这里
	// 就把 EvtPruneBefore 设到 2001,ts=1000 的行会在同一事务里被删掉 ——
	// "冲突保留最早值"就无从观察。清理单独用下一轮快照验证。
	if err := st.Snapshot(ctx, snap(2, 2000, 0,
		[]seq.EventDedup{{Key: key, Seq: 99, Ts: 2000}})); err != nil {
		t.Fatalf("snapshot 2: %v", err)
	}
	got, err = st.LoadEventDedup(ctx, []seq.EventKey{key})
	if err != nil {
		t.Fatalf("reload: %v", err)
	}
	if got[key] != 7 {
		t.Fatalf("key seq after conflict = %d, want 7 (first wins)", got[key])
	}

	// prune:EvtPruneBefore=2001 把 allocated_ts=1000 的行删掉。
	if err := st.Snapshot(ctx, snap(3, 3000, 2001, nil)); err != nil {
		t.Fatalf("snapshot 3 (prune): %v", err)
	}
	got, err = st.LoadEventDedup(ctx, []seq.EventKey{key})
	if err != nil {
		t.Fatalf("reload after prune: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("pruned row still visible: %v", got)
	}
}
