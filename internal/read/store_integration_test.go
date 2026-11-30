package read_test

// 集成测试:单调性、clamp、未读数,以及会话列表里的群资料。
// 没有 PG_TEST_DSN 时跳过。
//
// 这一层用真 PG 而不是 fake:三条要验的语义(GREATEST、clamp、LEFT JOIN
// 的 COALESCE)全在 SQL 里。用 fake 验它们等于在测自己写的 if。

import (
	"context"
	"os"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/read"
)

// schema 要按顺序建:read 的查询 join 了 conv / conv_member / conv_seq。
// conv 的群资料列(name/avatar/announcement)在 0003 建表里,ListDialogs 要读它们。
var schemaDDL = []string{
	"../../migrations/0001_init.sql",
	"../../migrations/0003_conv.sql",
	"../../migrations/0009_read.sql",
}

// testSchema 是本包专用的 PG schema。
//
// 不用 public:conv 包的集成测试也要建 conv / conv_member / conv_seq,
// 而 `go test ./...` 会让不同包并行跑同一个库。两个包各自 DROP TABLE
// 同一张表的结果不是"互相覆盖",而是 deadlock detected —— 一个看起来
// 像驱动 bug、实际是测试隔离没做好的报错。
const testSchema = "linkx_read_test"

// testPool 返回一个所有连接都指向 testSchema 的连接池。
func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("PG_TEST_DSN")
	if dsn == "" {
		t.Skip("PG_TEST_DSN 未设置,跳过 read 集成测试")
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
	// 简单协议:一个 Exec 里多条语句。
	cfg.DefaultQueryExecMode = pgx.QueryExecModeSimpleProtocol
	conn, err := pgx.ConnectConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect (simple protocol): %v", err)
	}
	defer func() { _ = conn.Close(ctx) }()

	// schema 名是全限定的,不依赖 search_path —— 第一条语句必须在
	// 那个 schema 还不存在时也能跑。
	if _, err := conn.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+testSchema); err != nil {
		t.Fatalf("create schema: %v", err)
	}

	// 先删再建:CREATE TABLE IF NOT EXISTS 会跳过已存在的表,表结构改动
	// 就测不出来。
	if _, err := conn.Exec(ctx, `DROP TABLE IF EXISTS conv_read, conv_member, conv, conv_seq CASCADE`); err != nil {
		t.Fatalf("drop: %v", err)
	}
	for _, f := range schemaDDL {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		if _, err := conn.Exec(ctx, string(b)); err != nil {
			t.Fatalf("exec %s: %v\n%s", f, err, b)
		}
	}
}

func exec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("exec %q: %v", sql, err)
	}
}

// seedGroup 建一个群,把 uids 加进去,并把会话推到 lastSeq。
func seedGroup(t *testing.T, pool *pgxpool.Pool, convID string, lastSeq int64, uids ...int64) {
	t.Helper()
	exec(t, pool, `INSERT INTO conv (conv_id, state, created_ts) VALUES ($1, 1, 1)`, convID)
	for i, u := range uids {
		// 第一个成员当群主:conv 表没有 owner_uid,群主只存在 conv_member.role=2,
		// 唯一索引保证每个会话最多一个在群群主。
		role := 0
		if i == 0 {
			role = 2
		}
		exec(t, pool, `INSERT INTO conv_member (conv_id, uid, role, state, muted_until, joined_ts)
			VALUES ($1, $2, $3, 1, 0, 1)`, convID, u, role)
	}
	if lastSeq > 0 {
		exec(t, pool, `INSERT INTO conv_seq (conv_id, last_seq) VALUES ($1, $2)`, convID, lastSeq)
	}
}

// 位置只前进不后退。多端并发上报时(平板读到 50、手机读到 100,到达顺序
// 不定),后到的 50 不能把位置拉回去 —— 否则未读数会倒退,用户看到红点
// 重新出现,而那是最容易被当成 bug 的现象。
func TestMarkReadNeverGoesBackward(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()
	seedGroup(t, pool, "g:1", 100, 1001)

	st, err := s.MarkRead(ctx, "g:1", 1001, 80)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	if st.LastSeq != 80 {
		t.Fatalf("last_seq = %d, want 80", st.LastSeq)
	}

	// 后到的旧值:落库仍是 80,返回值也是 80。
	st, err = s.MarkRead(ctx, "g:1", 1001, 50)
	if err != nil {
		t.Fatalf("backward: %v", err)
	}
	if st.LastSeq != 80 {
		t.Fatalf("after backward write last_seq = %d, want 80 (位置不能倒退)", st.LastSeq)
	}

	// 再前进:能走。
	st, err = s.MarkRead(ctx, "g:1", 1001, 90)
	if err != nil {
		t.Fatalf("forward: %v", err)
	}
	if st.LastSeq != 90 {
		t.Fatalf("last_seq = %d, want 90", st.LastSeq)
	}
}

// 回归测试:conv_seq 落后于实际进度时,上报的位置必须原样保留。
//
// 这是**实施时撞出来的**一个设计缺陷。最初的实现把上报值 clamp 到
// conv_seq.last_seq,理由是"不许预支未来的消息"。但 conv_seq 是定序器
// 的周期快照(默认 4 秒),不是每条消息同步落库 —— 刚发完消息就上报已读,
// conv_seq 里还是 0,于是位置被归零,而且不会自己恢复:用户的未读数
// 永久多了几条。
//
// 场景就写在这里:群里 0 条(conv_seq 无行),但用户说他读到 7 了。
// 数据库无法判断这是"客户端算错"还是"conv_seq 还没追上",而后者是常态。
// 所以只能信上报值。
func TestMarkReadAcceptsPositionAheadOfConvSeq(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()
	seedGroup(t, pool, "g:2", 0, 1001) // conv_seq 里没有这一行

	st, err := s.MarkRead(ctx, "g:2", 1001, 7)
	if err != nil {
		t.Fatalf("mark: %v", err)
	}
	if st.LastSeq != 7 {
		t.Fatalf("last_seq = %d, want 7(conv_seq 落后时不能把上报值抹掉)", st.LastSeq)
	}
}

// 一条消息都没有的会话(单聊还没发过):上报的位置照样保留。
// 语义上它是"我读到了第 5 条,只是那几条还没产生" —— 奇怪但无害,
// 而抹掉它会让下一次真实的已读上报也被误判。
func TestMarkReadEmptyConvKeepsReportedPosition(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()

	// 单聊:conv / conv_member 都没有行,conv_seq 也没有。
	st, err := s.MarkRead(ctx, "p:1001:2002", 1001, 5)
	if err != nil {
		t.Fatalf("mark: %v", err)
	}
	if st.LastSeq != 5 {
		t.Fatalf("last_seq = %d, want 5", st.LastSeq)
	}
}

// 上报超前时,未读数用 GREATEST 兜住,不能是负数 —— 那是要显示给用户的
// 数字,负数会让客户端画出很奇怪的东西。
func TestListDialogsClampsNegativeUnread(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()
	seedGroup(t, pool, "g:ahead", 10, 1001)

	if _, err := s.MarkRead(ctx, "g:ahead", 1001, 999); err != nil {
		t.Fatalf("mark: %v", err)
	}
	ds, err := s.ListDialogs(ctx, 1001, "", 500)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(ds) != 1 {
		t.Fatalf("dialogs = %+v", ds)
	}
	if ds[0].Unread != 0 {
		t.Fatalf("unread = %d, want 0(不能是负数)", ds[0].Unread)
	}
}

// 重复上报同一位置不刷 updated_ts。否则"最后活跃时间"会被无意义的
// 心跳变成假数据。
func TestMarkReadDoesNotTouchTSOnRepeat(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()
	seedGroup(t, pool, "g:3", 100, 1001)

	first, err := s.MarkRead(ctx, "g:3", 1001, 10)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := s.MarkRead(ctx, "g:3", 1001, 10)
	if err != nil {
		t.Fatalf("repeat: %v", err)
	}
	if second.UpdatedTS != first.UpdatedTS {
		t.Fatalf("同位置重复上报改了 updated_ts: %d -> %d", first.UpdatedTS, second.UpdatedTS)
	}
}

// 没有记录的 uid 不出现在结果里 —— 调用方应当理解成"没读过",不是
// "查询失败"。补一条 0 值记录没有意义。
func TestGetReadsOmitsUnknownUsers(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()
	seedGroup(t, pool, "g:4", 100, 1001, 1002)

	if _, err := s.MarkRead(ctx, "g:4", 1001, 40); err != nil {
		t.Fatalf("mark: %v", err)
	}
	states, err := s.GetReads(ctx, "g:4", []int64{1001, 1002})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(states) != 1 {
		t.Fatalf("got %d states, want 1 (只有 1001 有记录): %+v", len(states), states)
	}
	if states[0].UID != 1001 || states[0].LastSeq != 40 {
		t.Fatalf("state = %+v", states[0])
	}
}

// 会话列表的未读数:last_seq - last_read_seq。三种边界各一条:
// 从没读过(0)、读到最新(0)、读到中间(差额)。
func TestListDialogsUnread(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()

	seedGroup(t, pool, "g:never", 50, 1001) // 从没打开过
	seedGroup(t, pool, "g:all", 50, 1001)   // 读完了
	seedGroup(t, pool, "g:half", 50, 1001)  // 读到 20
	seedGroup(t, pool, "g:empty", 0, 1001)  // 一条消息都没有

	if _, err := s.MarkRead(ctx, "g:all", 1001, 50); err != nil {
		t.Fatalf("mark all: %v", err)
	}
	if _, err := s.MarkRead(ctx, "g:half", 1001, 20); err != nil {
		t.Fatalf("mark half: %v", err)
	}

	ds, err := s.ListDialogs(ctx, 1001, "", 500)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	got := map[string]read.Dialog{}
	for _, d := range ds {
		got[d.Conv] = d
	}
	if len(got) != 4 {
		t.Fatalf("got %d dialogs, want 4: %+v", len(got), ds)
	}
	cases := []struct {
		conv              string
		lastSeq, lastRead int64
		unread            int64
	}{
		{"g:never", 50, 0, 50},
		{"g:all", 50, 50, 0},
		{"g:half", 50, 20, 30},
		{"g:empty", 0, 0, 0},
	}
	for _, c := range cases {
		d, ok := got[c.conv]
		if !ok {
			t.Errorf("%s 不在列表里", c.conv)
			continue
		}
		if d.LastSeq != c.lastSeq || d.LastReadSeq != c.lastRead || d.Unread != c.unread {
			t.Errorf("%s = {last:%d read:%d unread:%d}, want {last:%d read:%d unread:%d}",
				c.conv, d.LastSeq, d.LastReadSeq, d.Unread, c.lastSeq, c.lastRead, c.unread)
		}
	}
}

// 列表里不该出现:已退群/被踢的会话、已解散的会话。
// 这三种都是"我还在这张表里但那个会话已经不属于我"的情形,而它们
// 恰恰是 LEFT JOIN 写错时最容易漏掉的。
func TestListDialogsSkipsLeftAndDissolved(t *testing.T) {
	pool := testPool(t)
	s := read.NewStore(pool)
	ctx := context.Background()

	seedGroup(t, pool, "g:left", 10, 1001)
	seedGroup(t, pool, "g:kicked", 10, 1001)
	seedGroup(t, pool, "g:dissolved", 10, 1001)
	seedGroup(t, pool, "g:ok", 10, 1001)

	// state: 2=主动退群 3=被踢
	exec(t, pool, `UPDATE conv_member SET state = 2 WHERE conv_id = 'g:left'`)
	exec(t, pool, `UPDATE conv_member SET state = 3 WHERE conv_id = 'g:kicked'`)
	exec(t, pool, `UPDATE conv SET state = 2 WHERE conv_id = 'g:dissolved'`)

	ds, err := s.ListDialogs(ctx, 1001, "", 500)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(ds) != 1 || ds[0].Conv != "g:ok" {
		t.Fatalf("dialogs = %+v, want 只有 g:ok", ds)
	}
}

// 群资料(名称/头像/人数/群主)必须跟着会话列表一次带出来。
//
// 走生产路径而不是手写 INSERT:conv.Store.CreateConv 负责把 name 落库,
// read.Store.ListDialogs 负责把它 join 出来。这条测试是这两个包的接缝 ——
// 单独测任何一边都看不出「建群时名字丢了」。
func TestListDialogsIncludesConvProfile(t *testing.T) {
	pool := testPool(t)
	cs := conv.NewStore(pool)
	rs := read.NewStore(pool)
	ctx := context.Background()

	const (
		convID = "g:profile"
		owner  = int64(2001)
		name   = "研发一组"
	)
	if err := cs.CreateConv(ctx, convID, name, owner); err != nil {
		t.Fatalf("create conv: %v", err)
	}
	// 两个普通成员。用 SQL 直接插:conv.Store.AddMember 会写 outbox,
	// 而 read 的测试 schema 不建 outbox 表(它不属于这个包)。
	exec(t, pool, `INSERT INTO conv_member (conv_id, uid, role, state, muted_until, joined_ts)
		VALUES ($1, 2002, 0, 1, 0, 1), ($1, 2003, 0, 1, 0, 1)`, convID)
	avatar := "https://cdn.example/avatar/g1.png"
	if changed, err := cs.UpdateConvInfo(ctx, convID, nil, &avatar, nil); err != nil || !changed {
		t.Fatalf("update avatar: changed=%v err=%v", changed, err)
	}

	ds, err := rs.ListDialogs(ctx, owner, "", 500)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(ds) != 1 {
		t.Fatalf("dialogs = %+v, want 1", ds)
	}
	d := ds[0]
	if d.Name != name {
		t.Fatalf("name = %q, want %q", d.Name, name)
	}
	if d.Avatar != avatar {
		t.Fatalf("avatar = %q, want %q", d.Avatar, avatar)
	}
	if d.MemberCount != 3 {
		t.Fatalf("member_count = %d, want 3(只算在群成员)", d.MemberCount)
	}
	if d.OwnerUID != owner {
		t.Fatalf("owner_uid = %d, want %d", d.OwnerUID, owner)
	}
}

// 改群名之后,下一次 ListDialogs 必须看到新名字。
//
// 群资料变更没有 conv_event(协议里没有对应事件类型,见 conv.Service.
// UpdateConvInfo 的注释),客户端刷新的唯一途径就是重新拉会话列表;
// 如果这里的 join 读不到新值,改名就等于没生效。
func TestListDialogsReflectsRenamedConv(t *testing.T) {
	pool := testPool(t)
	cs := conv.NewStore(pool)
	rs := read.NewStore(pool)
	ctx := context.Background()

	const (
		convID = "g:rename"
		owner  = int64(2101)
	)
	if err := cs.CreateConv(ctx, convID, "旧名字", owner); err != nil {
		t.Fatalf("create: %v", err)
	}
	// 成员数变化也要跟着走。
	exec(t, pool, `INSERT INTO conv_member (conv_id, uid, role, state, muted_until, joined_ts)
		VALUES ($1, 2102, 0, 1, 0, 1)`, convID)

	newName := "新名字"
	if changed, err := cs.UpdateConvInfo(ctx, convID, &newName, nil, nil); err != nil || !changed {
		t.Fatalf("rename: changed=%v err=%v", changed, err)
	}

	ds, err := rs.ListDialogs(ctx, owner, "", 500)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(ds) != 1 {
		t.Fatalf("dialogs = %+v", ds)
	}
	if ds[0].Name != newName {
		t.Fatalf("name = %q, want %q", ds[0].Name, newName)
	}
	if ds[0].MemberCount != 2 {
		t.Fatalf("member_count = %d, want 2", ds[0].MemberCount)
	}
}
