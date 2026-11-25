package conv_test

// 集成测试:校验规则跑在真实 PG 上。没有 PG_TEST_DSN 时跳过,
// 所以 `go test ./...` 在没有数据库的机器上也能过。
//
//	PG_TEST_DSN='postgres://postgres:test@127.0.0.1:55433/linkx' \
//	  go test ./conv/ -run TestRules -v
//
// 测试会执行 migrations/0003_conv.sql 并清空三张表,只能指向专用库。
//
// 用 conv_test 这个外部测试包,是为了 import ingress(它 import conv),
// 从而让「规则 + Store」作为整体被验证 —— 分开测各自都绿,
// 合起来照样可能读错状态。

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/ingress"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

// 顺序必须与 migrations 的编号一致:0005 依赖 0003 建的表。
var schemaFiles = []string{
	"../../migrations/0003_conv.sql",
	"../../migrations/0004_outbox.sql",
	"../../migrations/0005_owner_unique.sql",
	"../../migrations/0012_outbox_seq.sql",
}

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_TEST_DSN")
	if dsn == "" {
		t.Skip("PG_TEST_DSN 未设置,跳过 conv 集成测试")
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

// resetSchema 建表并清空。多语句 DDL 需要 simple protocol:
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
	defer func() { _ = conn.Close(ctx) }()

	// 用 DROP 而不是 TRUNCATE:TRUNCATE 不动索引,加了新约束的 migration
	// 会被 CREATE INDEX IF NOT EXISTS 跳过,于是测试跑在旧 schema 上。
	// 这会让「约束缺失」这类变异检测不出来 —— 实际踩过一次。
	if _, err := conn.Exec(ctx,
		"DROP TABLE IF EXISTS conv, conv_member, user_ban, conv_outbox CASCADE"); err != nil {
		t.Fatalf("drop tables: %v", err)
	}
	for _, f := range schemaFiles {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		if _, err := conn.Exec(ctx, string(b)); err != nil {
			t.Fatalf("exec %s: %v\n%s", f, err, b)
		}
	}
}

// harness 把 Store / Rules / Service 装在一起:生产里 core 就是这么接的。
type harness struct {
	pool *pgxpool.Pool
	st   *conv.Store
	r    *ingress.Rules
	svc  *conv.Service
}

func newHarness(t *testing.T) harness {
	t.Helper()
	pool := testPool(t)
	resetSchema(t, pool)
	st := conv.NewStore(pool)
	return harness{
		pool: pool,
		st:   st,
		r:    ingress.NewRules(ingress.RulesConfig{Status: st}),
		svc: conv.NewService(conv.ServiceConfig{
			Store:  st,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		}),
	}
}

func (h harness) send(t *testing.T, uid int64, convID string) error {
	t.Helper()
	// Rules 不看正文,所以 body 是什么不影响结果;但仍要塞一个合法值,
	// 免得将来 Rules 开始检查内容时这个测试莫名其妙地红。
	return h.r.Validate(context.Background(), ingress.Envelope{
		UID: uid, Conv: convID, Cmid: "c1",
	}, nil)
}

func (h harness) wantPass(t *testing.T, uid int64, convID string) {
	t.Helper()
	if err := h.send(t, uid, convID); err != nil {
		t.Fatalf("uid %d -> %s should pass, got %v", uid, convID, err)
	}
}

func (h harness) wantReject(t *testing.T, uid int64, convID string, want ingressv1.BusiCode) {
	t.Helper()
	err := h.send(t, uid, convID)
	var rej *ingress.BusiRejection
	if !errors.As(err, &rej) {
		t.Fatalf("uid %d -> %s: err = %v (%T), want BusiRejection", uid, convID, err, err)
	}
	if rej.Code != want {
		t.Fatalf("uid %d -> %s: code = %v (%q), want %v", uid, convID, rej.Code, rej.Msg, want)
	}
}

// TestRulesAgainstStore 走的是一条完整时序,不是零散断言:
// 每一条拒绝都由前一步的状态变更造成。这条链断了,就说明
// 「状态写入」和「校验读取」看到的不是同一份数据。
func TestRulesAgainstStore(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	const (
		group    = "g:42"
		owner    = int64(1001)
		member   = int64(1002)
		outsider = int64(1003)
	)

	if err := h.st.CreateConv(ctx, group, owner); err != nil {
		t.Fatalf("create conv: %v", err)
	}

	// 建群后 owner 立刻能发:CreateConv 里群与群主是同事务写入的。
	h.wantPass(t, owner, group)

	// 非成员被拒,且理由与「退群」不同。
	h.wantReject(t, outsider, group, ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP)

	if err := h.st.AddMember(ctx, group, owner, member); err != nil {
		t.Fatalf("add member: %v", err)
	}
	h.wantPass(t, member, group)

	// ---- 退群 ----
	changed, err := h.st.RemoveMember(ctx, group, member, member, false)
	if err != nil || !changed {
		t.Fatalf("remove member: changed=%v err=%v", changed, err)
	}
	// 这是本轮最重要的一条:退群之后紧接着发,必须立刻被拒。
	// 如果校验读的是「消息流消化过的状态」,这里会放行。
	h.wantReject(t, member, group, ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP)

	// 重复退群返回 false,不是错误。
	if changed, err := h.st.RemoveMember(ctx, group, member, member, false); err != nil || changed {
		t.Fatalf("second remove: changed=%v err=%v, want false/nil", changed, err)
	}

	// ---- 重新入群 ----
	if err := h.st.AddMember(ctx, group, owner, member); err != nil {
		t.Fatalf("re-add member: %v", err)
	}
	h.wantPass(t, member, group)

	// ---- 禁言 ----
	if changed, err := h.st.SetMute(ctx, group, owner, member, time.Now().Add(time.Minute), ""); err != nil || !changed {
		t.Fatalf("mute: changed=%v err=%v", changed, err)
	}
	h.wantReject(t, member, group, ingressv1.BusiCode_BUSI_CODE_MUTED)

	// 其他人不受影响。
	h.wantPass(t, owner, group)

	// 禁言到期即解除,不需要有人来解禁。
	if changed, err := h.st.SetMute(ctx, group, owner, member, time.Now().Add(-time.Second), ""); err != nil || !changed {
		t.Fatalf("expire mute: changed=%v err=%v", changed, err)
	}
	h.wantPass(t, member, group)

	// 重新入群会清掉禁言:禁言是在群期间的惩罚,不该被新一次加入继承。
	if changed, err := h.st.SetMute(ctx, group, owner, member, time.Now().Add(time.Minute), ""); err != nil || !changed {
		t.Fatalf("mute again: changed=%v err=%v", changed, err)
	}
	if _, err := h.st.RemoveMember(ctx, group, owner, member, true); err != nil {
		t.Fatalf("kick: %v", err)
	}
	if err := h.st.AddMember(ctx, group, owner, member); err != nil {
		t.Fatalf("re-add after kick: %v", err)
	}
	h.wantPass(t, member, group)

	// ---- 解散 ----
	if changed, err := h.st.DissolveConv(ctx, group, owner); err != nil || !changed {
		t.Fatalf("dissolve: changed=%v err=%v", changed, err)
	}
	h.wantReject(t, owner, group, ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND)
	h.wantReject(t, member, group, ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND)

	// 重复解散返回 false。
	if changed, err := h.st.DissolveConv(ctx, group, owner); err != nil || changed {
		t.Fatalf("second dissolve: changed=%v err=%v, want false/nil", changed, err)
	}

	// 不存在的会话。
	h.wantReject(t, owner, "g:404", ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND)
}

// TestBanAppliesToAllConvs 验证封禁是全局的:它在群成员判断之前生效。
func TestBanAppliesToAllConvs(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	const (
		group = "g:7"
		uid   = int64(2001)
	)
	if err := h.st.CreateConv(ctx, group, uid); err != nil {
		t.Fatalf("create conv: %v", err)
	}
	h.wantPass(t, uid, group)
	h.wantPass(t, uid, conv.PairConvID(uid, 2002))

	// 永久封禁。
	if err := h.st.Ban(ctx, uid, time.Time{}, "spam"); err != nil {
		t.Fatalf("ban: %v", err)
	}
	h.wantReject(t, uid, group, ingressv1.BusiCode_BUSI_CODE_BLOCKED)
	h.wantReject(t, uid, conv.PairConvID(uid, 2002), ingressv1.BusiCode_BUSI_CODE_BLOCKED)

	// 改成已过期的临时封禁:自动恢复,不需要 Unban。
	if err := h.st.Ban(ctx, uid, time.Now().Add(-time.Second), "expired"); err != nil {
		t.Fatalf("temp ban: %v", err)
	}
	h.wantPass(t, uid, group)

	// 未到期则继续拒绝。
	if err := h.st.Ban(ctx, uid, time.Now().Add(time.Minute), "cooling"); err != nil {
		t.Fatalf("temp ban: %v", err)
	}
	h.wantReject(t, uid, group, ingressv1.BusiCode_BUSI_CODE_BLOCKED)

	if changed, err := h.st.Unban(ctx, uid); err != nil || !changed {
		t.Fatalf("unban: changed=%v err=%v", changed, err)
	}
	h.wantPass(t, uid, group)

	if changed, err := h.st.Unban(ctx, uid); err != nil || changed {
		t.Fatalf("second unban: changed=%v err=%v, want false/nil", changed, err)
	}
}

// TestPairNeedsNoState 验证单聊不查库:库里空着也能发。
// 单聊的合法性来自「你是双方之一」,没有需要持久化的状态。
func TestPairNeedsNoState(t *testing.T) {
	h := newHarness(t)

	pair := conv.PairConvID(3001, 3002)
	h.wantPass(t, 3001, pair)
	h.wantPass(t, 3002, pair)
	h.wantReject(t, 3003, pair, ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP)
}

func TestCreateConvConflict(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	if err := h.st.CreateConv(ctx, "g:dup", 1); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := h.st.CreateConv(ctx, "g:dup", 1); !errors.Is(err, conv.ErrConvExists) {
		t.Fatalf("second create err = %v, want ErrConvExists", err)
	}
	// 已解散的群不能靠 CreateConv 复活:那会让旧成员的状态变得含糊
	// (行还在,state 却是 2)。要恢复就走明确的入群流程。
	if changed, err := h.st.DissolveConv(ctx, "g:dup", 1); err != nil || !changed {
		t.Fatalf("dissolve: changed=%v err=%v", changed, err)
	}
	if err := h.st.CreateConv(ctx, "g:dup", 1); !errors.Is(err, conv.ErrConvExists) {
		t.Fatalf("create after dissolve err = %v, want ErrConvExists", err)
	}
}

func TestMuteRequiresActiveMember(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	if err := h.st.CreateConv(ctx, "g:m", 1); err != nil {
		t.Fatalf("create: %v", err)
	}
	// 不在群里的人禁言没有意义,返回 false 而不是报错。
	if changed, err := h.st.SetMute(ctx, "g:m", 1, 999, time.Now().Add(time.Minute), ""); err != nil || changed {
		t.Fatalf("mute non-member: changed=%v err=%v, want false/nil", changed, err)
	}
}

// TestCanAccess 历史读取的权限判定。
//
// 它与校验规则读同一张表但结论不同:校验问「能不能发」(在群 + 未禁言),
// 这里问「能不能读」(在群)。禁言的人照样能翻历史,退群的人不能。
func TestCanAccess(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	const group = "g:access"
	if err := h.st.CreateConv(ctx, group, 1001); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := h.st.AddMember(ctx, group, 1001, 1002); err != nil {
		t.Fatalf("add member: %v", err)
	}
	// 1003 曾经在群里,后来退了 —— 「有过记录」不等于「能读」。
	if err := h.st.AddMember(ctx, group, 1001, 1003); err != nil {
		t.Fatalf("add member: %v", err)
	}
	if _, err := h.st.RemoveMember(ctx, group, 1003, 1003, false); err != nil {
		t.Fatalf("remove member: %v", err)
	}

	cases := []struct {
		name string
		uid  int64
		conv string
		want bool
	}{
		{"group owner", 1001, group, true},
		{"group member", 1002, group, true},
		{"left the group", 1003, group, false},
		{"never a member", 1004, group, false},
		{"unknown group", 1001, "g:none", false},
		{"pair sender", 1001, "p:1001:1002", true},
		{"pair peer", 1002, "p:1001:1002", true},
		{"pair outsider", 1003, "p:1001:1002", false},
		{"pair with self is not a pair", 1001, "p:1001:1001", false},
		{"zero uid", 0, group, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := h.st.CanAccess(ctx, c.conv, c.uid)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != c.want {
				t.Fatalf("CanAccess(%s, %d) = %v, want %v", c.conv, c.uid, got, c.want)
			}
		})
	}
}
