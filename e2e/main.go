// Command e2e 是对整条链路的手工验收:两个客户端连上网关,建群、发消息、
// 收推送、拉历史、退群后被拒。
//
// 它不替代单元测试 —— 它验的是「四个进程 + 四个中间件拼起来还能不能用」,
// 那件事单测一件也覆盖不了。
//
// 用法见同目录的 README.md。
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

const (
	gatewayAddr = "127.0.0.1:8080"
	coreAddr    = "127.0.0.1:9090"

	tkAlice = "tk-alice" // uid 1001
	tkBob   = "tk-bob"   // uid 1002
	tkCarol = "tk-carol" // uid 1003

	uidAlice = 1001
	uidBob   = 1002
	uidCarol = 1003

	convID = "g:e2e"

	// 冷数据下载端点的地址。它是部署配置,不属于协议 —— 服务端只下发
	// 相对路径,客户端自己拼。
	coldBaseURL = "http://127.0.0.1:9095"

	// 直接调 ConvService 时用的调用方身份,必须与 core.json / ingress.json
	// 的 auth.callers.e2e 一致。客户端(长连接)不需要它:那是另一套认证
	// (token → uid),走网关自己的 Authenticator。
	callerE2E   = "e2e"
	callerToken = "tk-e2e"
)

var failed int

// convSvc 是直连 ConvService 的客户端,供后段用例(媒体段要把 bob 加回群)
// 复用:主流程建群时一起拨好,不必每个用例各自维护连接。
var convSvc convv1.ConvServiceClient

func main() {
	hold := flag.Duration("hold", 0, "只认证并保持连接这么久,用于观察在线状态")
	multi := flag.Bool("multi", false, "多网关 + 崩溃场景套件(形态 B 拓扑,必须先 reset.sh)")
	rebal := flag.Bool("rebalance", false, "消费组扩缩容套件(形态 B 拓扑,必须先 reset.sh)")
	arc := flag.Bool("archive", false, "归档与冷读套件(需要 -pg,必须先 reset.sh)")
	audit := flag.Bool("audit", false, "业务消费组契约(必须先 reset.sh:用 FromStart 读全量)")
	revoke := flag.Bool("revoke", false, "撤回套件(需要 ingress/core 配了很短的 revoke_window,先 reset.sh)")
	admin := flag.Bool("admin", false, "后台撤回与管理端权限边界(先 reset.sh)")
	svc := flag.Bool("service", false, "服务端身份写入:bot 消息与通话记录(先 reset.sh)")
	rd := flag.Bool("read", false, "已读位置与未读数(先 reset.sh)")
	s1 := flag.Bool("s1", false, "S1 客户端能力:群资料/成员列表/用户资料(先 reset.sh)")
	offline := flag.Bool("offline", false, "S3 离线触达:收件人离线时事件出现在 NATS(先 reset.sh)")
	pgDSN := flag.String("pg", "", "PG 连接串,-archive 用")
	bench := flag.Int("bench", 0, "压测基线:发送 N 条单聊消息并统计吞吐/延迟(需要 e2e 环境已起)")
	benchConns := flag.Int("bench-conns", 0, "并发压测:会话对数量(每对两条连接);0 表示走单连接模式")
	benchPer := flag.Int("bench-per-conn", 100, "并发压测:每条发送连接的消息数")
	benchInflight := flag.Int("bench-inflight", 16,
		"并发压测:每条连接的在途未确认消息上限(0=不限,纯流水线)")
	flag.Parse()
	if *benchConns > 0 {
		if !runBenchConcurrent(*benchConns, *benchPer, *benchInflight) {
			os.Exit(1)
		}
		return
	}
	if *bench > 0 {
		if !runBench(*bench) {
			os.Exit(1)
		}
		return
	}
	if *hold > 0 {
		holdConn(*hold)
		return
	}
	if *multi {
		if !runMulti() {
			os.Exit(1)
		}
		return
	}
	if *rebal {
		if !runRebalance() {
			os.Exit(1)
		}
		return
	}
	if *arc {
		if !runArchive(*pgDSN) {
			os.Exit(1)
		}
		return
	}
	if *audit {
		if !runAudit() {
			os.Exit(1)
		}
		return
	}
	if *revoke {
		if !runRevoke() {
			os.Exit(1)
		}
		return
	}
	if *admin {
		if !runAdmin() {
			os.Exit(1)
		}
		return
	}
	if *svc {
		if !runService() {
			os.Exit(1)
		}
		return
	}
	if *rd {
		if !runRead() {
			os.Exit(1)
		}
		return
	}
	if *s1 {
		if !runS1() {
			os.Exit(1)
		}
		return
	}
	if *offline {
		if !runOfflinePush() {
			os.Exit(1)
		}
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// ---- 1. 建群(直接打 ConvService,客户端没有这个能力) ----
	conn, err := grpc.NewClient(coreAddr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(callerE2E, callerToken)...)...)
	if err != nil {
		fatal("dial core", err)
	}
	conv := convv1.NewConvServiceClient(conn)
	convSvc = conv

	_, err = conv.CreateConv(ctx, &convv1.CreateConvRequest{ConvId: convID, OwnerUid: uidAlice})
	if err != nil {
		fatal("create conv", err)
	}
	ok("建群 %s,群主 %d", convID, uidAlice)

	// ---- 2. 两个客户端连上网关 ----
	alice, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect alice", err)
	}
	defer alice.Close()
	bob, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect bob", err)
	}
	defer bob.Close()

	alice.auth(tkAlice, "ios")
	bob.auth(tkBob, "android")
	ok("alice(%d) / bob(%d) 认证通过", alice.uid, bob.uid)

	// ---- 3. 加人 ----
	if _, err := conv.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: convID, ActorUid: uidAlice, Uid: uidBob,
	}); err != nil {
		fatal("add member", err)
	}
	ok("bob 入群")

	// ---- 4. 时间线:入群事件 + 用户消息 ----
	//
	// 事件是管理接口返回前同步推进 raw 的(见 conv.Relay),所以它一定比
	// 后面发的消息先拿到 seq。这条顺序是「先发消息后显示入群」那个 bug 的
	// 回归点,必须验。
	ev := bob.expectPush(convID, time.Second)
	if ev.GetKind() != "conv_event" {
		fail("第一条推送 kind=%q, want conv_event(入群事件)", ev.GetKind())
	} else {
		var ce convv1.ConvEvent
		if err := proto.Unmarshal(ev.GetBody(), &ce); err != nil {
			fail("解 ConvEvent: %v", err)
		} else if ce.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED ||
			ce.GetTargetUid() != uidBob {
			fail("入群事件 = %v/%d, want MEMBER_JOINED/%d", ce.GetType(), ce.GetTargetUid(), uidBob)
		} else {
			ok("bob 收到入群事件 seq=%d", ev.GetSeq())
		}
	}
	// alice 是 actor,同样会收到这条事件。
	alice.expectPush(convID, time.Second)

	// ---- 5. 发一条消息 ----
	seq := alice.sendMsg(convID, "c1", []byte("hello from alice"))
	ok("alice 发送,ack seq=%d", seq)

	// 两个人都该收到:发送者的其他端也要同步,这里 alice 只有一个端,
	// 收自己发的消息是预期行为(客户端按 seq 去重)。
	ap := alice.expectPush(convID, 3*time.Second)
	bp := bob.expectPush(convID, 3*time.Second)

	checkPush := func(name string, got *gatewayv1.Push) {
		if got.GetSeq() != seq {
			fail("%s 收到 seq=%d, want %d", name, got.GetSeq(), seq)
			return
		}
		if textOf(got.GetBody()) != "hello from alice" {
			fail("%s body=%q", name, textOf(got.GetBody()))
			return
		}
		if got.GetSender() != "1001" {
			fail("%s sender=%q, want \"1001\"", name, got.GetSender())
			return
		}
		if got.GetKind() != "" {
			fail("%s kind=%q, want empty", name, got.GetKind())
			return
		}
		ok("%s 收到推送 seq=%d body=%q", name, got.GetSeq(), textOf(got.GetBody()))
	}
	checkPush("alice", ap)
	checkPush("bob", bp)
	if ap.GetTs() == 0 || bp.GetTs() == 0 {
		fail("推送缺 ts: alice=%d bob=%d", ap.GetTs(), bp.GetTs())
	}

	// ---- 6. 历史:bob 应看到 [入群事件, 消息] ----
	page := bob.historyUntil(convID, 2, 3*time.Second)
	if len(page.GetMsgs()) != 2 {
		fail("bob 历史 %d 条, want 2(入群事件 + 消息)", len(page.GetMsgs()))
	} else {
		m0, m1 := page.GetMsgs()[0], page.GetMsgs()[1]
		if m0.GetKind() != "conv_event" {
			fail("历史第 1 条 kind=%q, want conv_event", m0.GetKind())
		}
		if m1.GetSeq() != seq || textOf(m1.GetBody()) != "hello from alice" {
			fail("历史第 2 条 = seq %d body %q", m1.GetSeq(), textOf(m1.GetBody()))
		}
		if m0.GetSeq() >= m1.GetSeq() {
			fail("历史顺序错:事件 seq=%d 消息 seq=%d", m0.GetSeq(), m1.GetSeq())
		}
		if m0.GetSeq() != 1 || m1.GetSeq() != 2 {
			fail("seq 应从 1 连续:事件=%d 消息=%d", m0.GetSeq(), m1.GetSeq())
		}
		ok("bob 拉历史 2 条,seq 连续(事件=%d 消息=%d)", m0.GetSeq(), m1.GetSeq())
	}

	// ---- 7. 非成员拉历史 → FORBIDDEN ----
	carol, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect carol", err)
	}
	defer carol.Close()
	carol.auth(tkCarol, "web")
	code := carol.historyErr(&gatewayv1.HistoryRequest{Conv: convID})
	if code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("carol 拉历史错误码 = %v, want FORBIDDEN", code)
	} else {
		ok("非成员 carol 拉历史被拒(FORBIDDEN)")
	}

	// ---- 8. 退群后:发消息被拒,历史也读不到 ----
	if _, err := conv.RemoveMember(ctx, &convv1.RemoveMemberRequest{
		ConvId: convID, ActorUid: uidBob, Uid: uidBob,
	}); err != nil {
		fatal("remove member", err)
	}
	ok("bob 退群")
	bob.expectPush(convID, 2*time.Second) // MEMBER_LEFT 事件

	code = bob.historyErr(&gatewayv1.HistoryRequest{Conv: convID})
	if code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("退群后拉历史错误码 = %v, want FORBIDDEN", code)
	} else {
		ok("退群后拉历史被拒")
	}

	// ---- 8.1 退群之后不该再收到群消息 ----
	//
	// 这是群成员缓存的核心承诺。缓存靠「pusher 处理到 MEMBER_LEFT 事件时
	// 丢掉该会话的条目」失效,而那条事件在流里排在下面这条消息之前 ——
	// 失效没生效的话,bob 会继续收到他已经退出的群的消息,而那是一条
	// 信息泄露,不是「多推了一条」。
	afterLeave := alice.sendMsg(convID, "c-after-leave", []byte("after bob left"))
	if bob.expectNoPush(convID, 2*time.Second) {
		ok("退群后不再收到群消息(缓存按事件失效)")
	} else {
		fail("bob 已退群,却仍收到 seq=%d 的群消息", afterLeave)
	}

	// ---- 9. 单聊不落库,但历史可读 ----
	pairSeq := alice.sendMsg("p:1001:1002", "p1", []byte("dm"))
	ok("alice 发单聊,ack seq=%d", pairSeq)
	pairPage := alice.historyUntil("p:1001:1002", 1, 3*time.Second)
	if len(pairPage.GetMsgs()) != 1 || textOf(pairPage.GetMsgs()[0].GetBody()) != "dm" {
		fail("单聊历史 = %+v", pairPage.GetMsgs())
	} else {
		ok("单聊历史可读(1 条)")
	}

	// ---- 9b. 已读回执:MarkRead → 对方收到 kind="read" 推送 ----
	//
	// 回执不占 seq(NATS fire-and-forget,见 deliver.KindReadReceipt),
	// 丢了由 GetReads 兜底 —— 所以这里只断言「双向都到达」,不断言时效
	// 与不丢。body 是 readv1.ReadReceipt:谁读到、读到哪,由 conv_id
	// 解析出收件人,事件不携带。
	alice.markRead("p:1001:1002", pairSeq)
	rp := bob.expectPushWhere("p:1001:1002",
		func(p *gatewayv1.Push) bool { return p.GetKind() == "read" }, 5*time.Second)
	if rp == nil {
		fail("bob 没收到 alice 的已读回执")
	} else {
		var rr readv1.ReadReceipt
		if err := proto.Unmarshal(rp.GetBody(), &rr); err != nil {
			fail("解 ReadReceipt: %v", err)
		} else if rr.GetUid() != uidAlice || rr.GetSeq() != pairSeq {
			fail("回执内容 = %+v, want uid=%d seq=%d", &rr, uidAlice, pairSeq)
		} else {
			ok("bob 收到已读回执:alice 读到 seq=%d", rr.GetSeq())
		}
	}
	bob.markRead("p:1001:1002", pairSeq)
	rp2 := alice.expectPushWhere("p:1001:1002",
		func(p *gatewayv1.Push) bool { return p.GetKind() == "read" }, 5*time.Second)
	if rp2 == nil {
		fail("alice 没收到 bob 的已读回执")
	} else {
		var rr readv1.ReadReceipt
		if err := proto.Unmarshal(rp2.GetBody(), &rr); err != nil {
			fail("解 ReadReceipt: %v", err)
		} else if rr.GetUid() != uidBob {
			fail("回执 uid = %d, want %d", rr.GetUid(), uidBob)
		} else {
			ok("alice 收到已读回执:bob 读到 seq=%d", rr.GetSeq())
		}
	}

	// ---- 10. 幂等:同一 cmid 重发拿回原 seq ----
	dupSeq := alice.sendMsg(convID, "c1", []byte("hello from alice"))
	if dupSeq != seq {
		fail("重发同 cmid 拿到 seq=%d, want %d", dupSeq, seq)
	} else {
		ok("重发同 cmid 命中幂等,拿回 seq=%d", dupSeq)
	}
	// 命中去重不会再推一次,但也可能有一条在途 —— 不强制断言。

	// ---- 11. 断线补缺口(FORWARD) ----
	// alice 还在群里,用她的连接验方向语义。
	gap := alice.history(&gatewayv1.HistoryRequest{
		Conv:      convID,
		Direction: historyv1.Direction_DIRECTION_FORWARD,
		Seq:       0,
		Limit:     50,
	})
	if len(gap.GetMsgs()) < 2 {
		fail("FORWARD 从 0 开始只有 %d 条", len(gap.GetMsgs()))
	} else if first := gap.GetMsgs()[0].GetSeq(); first != 1 {
		fail("FORWARD 首条 seq=%d, want 1", first)
	} else {
		ok("FORWARD 从 0 拉到 %d 条,首条 seq=%d", len(gap.GetMsgs()), first)
	}

	// bob 已退群,FORWARD 也不该给。
	if code := bob.historyErr(&gatewayv1.HistoryRequest{
		Conv: convID, Direction: historyv1.Direction_DIRECTION_FORWARD,
	}); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("退群后 FORWARD 没被拒:%v", code)
	}

	// ---- 12. 同一会话连续发，seq 必须连续无空洞 ----
	const burst = 10
	first := int64(0)
	for i := 0; i < burst; i++ {
		sq := alice.sendMsg(convID, fmt.Sprintf("burst-%d", i), []byte("b"))
		if i == 0 {
			first = sq
		} else if sq != first+int64(i) {
			fail("第 %d 条 seq=%d, want %d(会话内必须连续)", i, sq, first+int64(i))
		}
	}
	ok("连续发 %d 条,seq = %d..%d 无空洞", burst, first, first+burst-1)
	// ack 只代表定序完成,落库是另一个消费者的事。分页断言前先等它追平。
	if got := len(alice.historyUntil(convID, int(first)+burst-1, 5*time.Second).GetMsgs()); got < int(first)+burst-1 {
		fail("落库追平失败:只有 %d 条", got)
	}

	// ---- 13. 分页:BACKWARD 一页一页往前翻,能翻到 seq=1 ----
	cursor := int64(0)
	var collected []int64
	for page := 0; page < 20; page++ {
		r := alice.history(&gatewayv1.HistoryRequest{
			Conv: convID, Seq: cursor, Limit: 3,
			Direction: historyv1.Direction_DIRECTION_BACKWARD,
		})
		msgs := r.GetMsgs()
		if len(msgs) == 0 {
			break
		}
		for _, m := range msgs {
			collected = append(collected, m.GetSeq())
		}
		cursor = msgs[0].GetSeq()
		if !r.GetHasMore() {
			break
		}
	}
	if len(collected) == 0 {
		fail("分页没拿到任何消息")
	} else {
		// collected 是按「页」倒着积累的,每页内部升序 —— 所以最后一个
		// 元素不是最小 seq,得整体取 min。这里原来写的是取末元素,它只在
		// 「总条数 = 3k+1」时才恰好成立,多一条消息就假红。
		minSeq := collected[0]
		for _, sq := range collected {
			if sq < minSeq {
				minSeq = sq
			}
		}
		if minSeq != 1 {
			fail("翻到最后一页,最小 seq=%d, want 1", minSeq)
		} else {
			ok("分页 limit=3 翻完 %d 条,最小 seq=1", len(collected))
		}
	}

	// ---- 14. 帧预算截断:4 条 20KB 的消息装不进一帧 ----
	//
	// 用 Custom 而不是 Text:文本有 4000 rune 的上限(长文该走 File 或 Card),
	// 而这条断言测的是帧预算,不是内容规则。Custom 不受文本规则约束。
	big := make([]byte, 20<<10)
	for i := range big {
		big[i] = byte('a' + i%26)
	}
	bigContent := &msgv1.Content{Body: &msgv1.Content_Custom{Custom: &msgv1.Custom{
		Type: "test.big", Payload: big,
	}}}
	for i := 0; i < 4; i++ {
		alice.sendMsgRaw(convID, fmt.Sprintf("big-%d", i), bigContent)
	}
	// 同理,四条约 80KB 要等它们全部落库再断言截断 —— 否则截断的假象
	// 可能只是「还没写完」。
	alice.historyUntil(convID, int(first)+burst-1+4, 5*time.Second)
	maxSeq := first + int64(burst) - 1 + 4
	r := alice.history(&gatewayv1.HistoryRequest{Conv: convID, Limit: 10})
	n := len(r.GetMsgs())
	total := 0
	for _, m := range r.GetMsgs() {
		total += len(m.GetBody())
	}
	switch {
	case n >= 10:
		fail("20KB × 4 拉了 %d 条,应该被帧预算截断", n)
	case !r.GetHasMore():
		fail("截断时必须置 has_more,否则客户端会以为拉完了")
	case total > 64<<10:
		fail("一帧塞了 %d 字节,超过 64KB 上限", total)
	case r.GetMsgs()[n-1].GetSeq() != maxSeq:
		// BACKWARD 砍掉的是更早的那些:客户端拿这一页最小的 seq 往回翻,
		// 砍掉最新的会让它永远拿不到。
		fail("截断后最大 seq=%d,want %d(BACKWARD 必须保留最新的)",
			r.GetMsgs()[n-1].GetSeq(), maxSeq)
	default:
		ok("帧预算截断:limit=10 实际 %d 条 / %d KB,保留到 seq=%d",
			n, total>>10, r.GetMsgs()[n-1].GetSeq())
	}

	// ---- 会话管理协议:建群/加人/退群/解散(独立函数,自己拨连接) ----
	//
	// 放在吊销用例**之前**:convops 还要用 carol 的 token,而吊销用例
	// revoke 的正是 tk-carol。顺序反过来,carol 会在 convops 中途认证失败,
	// 且失败原因(authmock 还记着上一轮的 revoke)与被测代码毫无关系。
	runConvOps()

	// ---- 媒体:上传 → 发消息 → 下载(独立 HTTP 服务) ----
	//
	// 只依赖 alice/bob 的 token,不受吊销用例影响,放在它前后都行;
	// 排在这里是因为它验的链路(上传 → 消息 → 推送 → 下载)依赖前面
	// 已经建好的 convID 会话。
	runMedia()

	// ---- 认证走独立认证服务:吊销语义 ----
	//
	// 网关自己的静态 token 表做不到这件事(token 存在配置里,改了要重启),
	// 所以这条用例是「网关真的在调认证服务」的正面验证,不只是配置切换。
	//
	// 网关的 cache_ttl 是 2s(见 gateway.json 的注释):吊销必须先等缓存
	// 过期,否则「回源拿到 UNAUTHENTICATED」这步根本不会发生,用例验的
	// 就不是吊销而是缓存。
	revokeToken(tkCarol)
	time.Sleep(3 * time.Second)
	{
		cc, err := dial(gatewayAddr)
		if err != nil {
			fatal("connect carol(吊销后)", err)
		}
		defer cc.Close()
		if code := cc.authErr(tkCarol, "web"); code != gatewayv1.ErrorCode_ERROR_CODE_AUTH_FAILED {
			fail("吊销后的 token 错误码 = %v, want AUTH_FAILED", code)
		}
		ok("吊销后的 token 被拒(AUTH_FAILED)")
		// alice 不受影响:吊销是 per-token 的,且 alice 的缓存独立于 carol。
		aa, err := dial(gatewayAddr)
		if err != nil {
			fatal("connect alice(吊销后)", err)
		}
		defer aa.Close()
		aa.auth(tkAlice, "web")
		ok("吊销只影响被吊销的 token,其他用户照常认证")
	}

	// ---- 管理查询:后台不直连 PG ----
	//
	// 必须在套件最末尾:它是只读的,查的是前面所有用例累积的
	// 会话与消息,放早了断言的「已知事实」还不存在。
	runAdminQuery()

	fmt.Println()
	if failed > 0 {
		fmt.Printf("✗ %d 项失败\n", failed)
		os.Exit(1)
	}
	fmt.Println("✓ 全部通过")
}

// holdConn 认证后保持连接,什么都不做。
//
// 用来在外部观察在线状态:连接活着时 Redis 里应该有 online:<uid>,
// 网关被 kill -9 之后应该靠 TTL 自己消失。
func holdConn(d time.Duration) {
	c, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect", err)
	}
	defer c.Close()
	c.auth(tkAlice, "ios")
	ok("uid %d 认证通过,保持 %v", c.uid, d)
	time.Sleep(d)
	fmt.Println("  连接关闭")
}

// ---- 断言 ----

func ok(format string, args ...any) {
	fmt.Printf("  ✓ "+format+"\n", args...)
}

func fail(format string, args ...any) {
	failed++
	fmt.Printf("  ✗ "+format+"\n", args...)
}

func fatal(what string, err error) {
	fmt.Printf("  ✗ %s: %v\n", what, err)
	// multi 套件托管着 sequencer / gateway2 的进程句柄,退出前必须收掉,
	// 否则一次失败会留下一组孤儿进程占着端口和消费组。
	runCleanups()
	os.Exit(1)
}
