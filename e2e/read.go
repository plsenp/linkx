package main

import (
	"context"
	"strconv"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// ---- 已读位置的客户端方法 ----

// markRead 上报已读,返回落库后的位置(服务端可能 clamp 或已被别的端推得更远)。
func (c *client) markRead(conv string, seq int64) int64 {
	s := c.send(cmdRead, mustMarshal(&gatewayv1.ReadRequest{Conv: conv, Seq: seq}))
	f := c.expect(cmdReadAck, s, 10*time.Second)
	if f == nil || f.Cmd != cmdReadAck {
		fail("%d 上报已读期望 ReadAck,拿到 cmd=%v", c.uid, f)
		return 0
	}
	var ack gatewayv1.ReadAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		fail("解 ReadAck: %v", err)
		return 0
	}
	return ack.LastSeq
}

// markReadErr 上报已读并期望错误帧,返回错误码。
func (c *client) markReadErr(conv string, seq int64) gatewayv1.ErrorCode {
	s := c.send(cmdRead, mustMarshal(&gatewayv1.ReadRequest{Conv: conv, Seq: seq}))
	f := c.expect(cmdReadAck, s, 10*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("%d 上报已读期望错误帧,拿到 %v", c.uid, f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

// queryReads 查一组用户的已读位置。uids 为空表示查自己。
func (c *client) queryReads(conv string, uids []int64) []*readv1.ReadState {
	s := c.send(cmdReadQuery, mustMarshal(&gatewayv1.ReadQuery{Conv: conv, Uids: uids}))
	f := c.expect(cmdReadQueryResult, s, 10*time.Second)
	if f == nil || f.Cmd != cmdReadQueryResult {
		fail("%d 查已读期望结果帧,拿到 %v", c.uid, f)
		return nil
	}
	var res gatewayv1.ReadQueryResult
	if err := proto.Unmarshal(f.Payload, &res); err != nil {
		fail("解 ReadQueryResult: %v", err)
		return nil
	}
	return res.GetReads()
}

// queryReadsErr 查已读并期望错误帧。
func (c *client) queryReadsErr(conv string, uids []int64) gatewayv1.ErrorCode {
	s := c.send(cmdReadQuery, mustMarshal(&gatewayv1.ReadQuery{Conv: conv, Uids: uids}))
	f := c.expect(cmdReadQueryResult, s, 10*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("%d 查已读期望错误帧,拿到 %v", c.uid, f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

// waitUnread 轮询会话列表直到某一行的 unread 等于 want,或超时后返回最后一次结果。
//
// 需要轮询是因为 last_seq 来自 conv_seq,而它是定序器的**周期快照**
// (默认 4 秒),不是每条消息同步落库。刚发的消息在这 4 秒里还不计入
// 未读 —— 这是刻意的取舍(每条消息同步 upsert conv_seq 会把定序器的
// 吞吐砍一半),代价是会话列表的未读数最终一致而不是实时一致。
//
// 客户端不受这个窗口影响:它收到推送时自己 +1,本地增量覆盖了那几秒。
// 这里轮询是为了验服务端最终算对,不是为了让服务端假装实时。
//
// 条件写成闭包而不是"unread == want":一条断言可能同时在意 last_seq
// 和 unread,而只等 unread 会在 unread 恰好已经是目标值时立刻返回 ——
// 那时 last_seq 还是旧的,断言看起来在跑,验的却是半截状态。
func (c *client) waitDialog(conv string, ok func(*readv1.Dialog) bool, timeout time.Duration) *readv1.Dialog {
	deadline := time.Now().Add(timeout)
	var last *readv1.Dialog
	for {
		last = findDialog(c.dialogs(), conv)
		if last != nil && ok(last) {
			return last
		}
		if time.Now().After(deadline) {
			return last
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// dialogs 拉会话列表。
func (c *client) dialogs() []*readv1.Dialog {
	s := c.send(cmdDialogs, nil)
	f := c.expect(cmdDialogsResult, s, 10*time.Second)
	if f == nil || f.Cmd != cmdDialogsResult {
		fail("%d 拉会话列表期望结果帧,拿到 %v", c.uid, f)
		return nil
	}
	var res gatewayv1.DialogsResult
	if err := proto.Unmarshal(f.Payload, &res); err != nil {
		fail("解 DialogsResult: %v", err)
		return nil
	}
	return res.GetDialogs()
}

// ---- 套件 ----

const readConv = "g:e2e-read"

// runRead 验已读位置的三条性质,以及它们为什么必须这样。
//
// 已读位置不在消息流里(不占 seq、不进历史、不进归档),所以它没有
// "消息"要验:要验的是**一个单调前进的指针**和**由它算出来的未读数**。
//
// 前提:先跑 reset.sh。
func runRead() bool {
	before := failed

	ctx := context.Background()
	conn, err := grpc.NewClient(coreAddr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(callerE2E, callerToken)...)...)
	if err != nil {
		fail("dial core: %v", err)
		return false
	}
	defer conn.Close()
	conv := convv1.NewConvServiceClient(conn)

	if _, err := conv.CreateConv(ctx, &convv1.CreateConvRequest{ConvId: readConv, OwnerUid: uidAlice}); err != nil {
		fail("建群: %v", err)
		return false
	}
	if _, err := conv.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: readConv, ActorUid: uidAlice, Uid: uidBob,
	}); err != nil {
		fail("加 bob: %v", err)
		return false
	}
	ok("建群 %s,alice / bob 在里面", readConv)

	alice, err := dial(gatewayAddr)
	if err != nil {
		fail("连接网关(alice): %v", err)
		return false
	}
	defer alice.Close()
	alice.auth(tkAlice, "rd-a")

	bob, err := dial(gatewayAddr)
	if err != nil {
		fail("连接网关(bob): %v", err)
		return false
	}
	defer bob.Close()
	bob.auth(tkBob, "rd-b")

	// 建群与加人产生的事件先清掉(它们的 conv 也是这个,不丢会干扰后面的
	// 推送断言 —— 而这个套件不验推送)。
	alice.drain(400 * time.Millisecond)
	bob.drain(400 * time.Millisecond)

	// ---- 1. alice 发 3 条 ----
	var last int64
	for i := int64(1); i <= 3; i++ {
		last = alice.sendMsg(readConv, "rd-"+itoa(i), []byte("第"+itoa(i)+"条"))
	}
	ok("alice 发 3 条,last_seq=%d", last)

	// ---- 2. bob 上报已读,落库位置与上报一致 ----
	if got := bob.markRead(readConv, last); got != last {
		fail("bob 上报 %d,落库 %d", last, got)
	} else {
		ok("bob 上报已读到 %d,落库一致", got)
	}

	// ---- 3. alice 查得到 bob 的已读 ----
	states := alice.queryReads(readConv, []int64{uidBob})
	if len(states) != 1 || states[0].GetUid() != uidBob || states[0].GetLastSeq() != last {
		fail("alice 查 bob 已读 = %+v, want uid=%d seq=%d", states, uidBob, last)
	} else {
		ok("alice 查到 bob 读到 %d", states[0].GetLastSeq())
	}

	// ---- 4. 旧值不倒退 ----
	//
	// 多端并发上报时(平板读到 1、手机读到 3,到达顺序不定),后到的旧值
	// 不能把位置拉回去。没有这条,未读数会倒退 —— 用户看到红点重新出现,
	// 而那是最容易被当成 bug 的现象,且极难复现。
	if got := bob.markRead(readConv, 1); got != last {
		fail("上报旧值 1 后落库 %d, want %d(位置只能前进)", got, last)
	} else {
		ok("上报旧值不倒退(仍为 %d)", got)
	}

	// ---- 5. conv_seq 还没追上时,上报的位置不能被抹掉 ----
	//
	// 这是实施时撞出来的一个设计缺陷:最初把上报值 clamp 到 conv_seq
	// 的 last_seq,理由是"不许预支未来的消息"。但 conv_seq 是定序器的
	// **周期快照**(默认 4 秒),不是每条消息同步落库 —— 刚发完就上报,
	// conv_seq 里还是 0,位置被归零且不会自己恢复:用户的未读数永久多几条。
	//
	// 用一个新建的群来复现:发一条,立刻上报。中间的时间差远小于 4 秒,
	// 所以它必然跑在快照之前。
	hotConv := "g:e2e-read-hot"
	if _, err := conv.CreateConv(ctx, &convv1.CreateConvRequest{ConvId: hotConv, OwnerUid: uidAlice}); err != nil {
		fail("建热群: %v", err)
		return false
	}
	if _, err := conv.AddMember(ctx, &convv1.AddMemberRequest{
		ConvId: hotConv, ActorUid: uidAlice, Uid: uidBob,
	}); err != nil {
		fail("加 bob 到热群: %v", err)
		return false
	}
	hotSeq := alice.sendMsg(hotConv, "rd-hot-1", []byte("刚发的一条"))
	if got := bob.markRead(hotConv, hotSeq); got != hotSeq {
		fail("刚发完就上报,落库 %d, want %d(conv_seq 还没追上,不能抹掉上报值)", got, hotSeq)
	} else {
		ok("conv_seq 还没追上时上报不丢(落库 %d)", got)
	}

	// ---- 6. 会话列表:已读完,未读 0 ----
	d := bob.waitDialog(readConv, func(d *readv1.Dialog) bool {
		return d.GetLastSeq() == last && d.GetUnread() == 0
	}, 8*time.Second)
	if d == nil {
		fail("bob 的会话列表里没有 %s", readConv)
	} else if d.GetUnread() != 0 || d.GetLastSeq() != last || d.GetLastReadSeq() != last {
		fail("bob 的 dialog = {last=%d read=%d unread=%d}, want {last=%d read=%d unread=0}",
			d.GetLastSeq(), d.GetLastReadSeq(), d.GetUnread(), last, last)
	} else {
		ok("bob 的会话列表:last=%d read=%d unread=0", d.GetLastSeq(), d.GetLastReadSeq())
	}

	// ---- 7. 又发一条 → 未读 1 ----
	newSeq := alice.sendMsg(readConv, "rd-4", []byte("第4条"))
	if d := bob.waitDialog(readConv, func(d *readv1.Dialog) bool {
		return d.GetLastSeq() == newSeq && d.GetUnread() == 1
	}, 8*time.Second); d == nil {
		fail("会话列表里没有 %s", readConv)
	} else if d.GetUnread() != 1 || d.GetLastSeq() != newSeq {
		fail("新消息后 {unread=%d last=%d}, want {unread=1 last=%d}(等 conv_seq 追上后)",
			d.GetUnread(), d.GetLastSeq(), newSeq)
	} else {
		ok("新消息后未读数 = %d", d.GetUnread())
	}

	// ---- 8. 空 uids 查自己 ----
	if states := bob.queryReads(readConv, nil); len(states) != 1 || states[0].GetUid() != uidBob {
		fail("空 uids 应查自己,got %+v", states)
	} else {
		ok("空 uids 查到的是自己(uid=%d)", states[0].GetUid())
	}

	// ---- 9. 非成员不能上报 ----
	//
	// 没有这条,任何人持令牌就能把别人的红点清掉 —— 而未读数是"我的状态",
	// 被别人改是最难排查的一类 bug。
	carol, err := dial(gatewayAddr)
	if err != nil {
		fail("连接网关(carol): %v", err)
		return false
	}
	defer carol.Close()
	carol.auth(tkCarol, "rd-c")

	if code := carol.markReadErr(readConv, 1); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("非成员上报已读返回 %v, want FORBIDDEN", code)
	} else {
		ok("非成员上报已读被拒(FORBIDDEN)")
	}

	// ---- 10. 非成员不能查别人的已读 ----
	//
	// 这条不只是隐私:不加的话任何持令牌的调用方都能枚举任意会话的
	// 成员活跃度。
	if code := carol.queryReadsErr(readConv, []int64{uidAlice, uidBob}); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("非成员查已读返回 %v, want FORBIDDEN", code)
	} else {
		ok("非成员查别人已读被拒(FORBIDDEN)")
	}

	// ---- 11. 单聊也能用 ----
	//
	// 单聊没有 conv_member 行,权限走 ParsePair。已读对单聊是刚需
	// (红点),这条不能只验群。
	pair := "p:" + itoa(uidAlice) + ":" + itoa(uidBob)
	ps := alice.sendMsg(pair, "rd-pair-1", []byte("单聊一条"))
	if got := bob.markRead(pair, ps); got != ps {
		fail("单聊上报已读落库 %d, want %d", got, ps)
	} else {
		ok("单聊已读上报成功(seq=%d)", got)
	}
	if states := alice.queryReads(pair, []int64{uidBob}); len(states) != 1 || states[0].GetLastSeq() != ps {
		fail("单聊查已读 = %+v", states)
	} else {
		ok("单聊查得到对方已读(seq=%d)", states[0].GetLastSeq())
	}

	return failed == before
}

func itoa(n int64) string { return strconv.FormatInt(n, 10) }

func findDialog(ds []*readv1.Dialog, conv string) *readv1.Dialog {
	for _, d := range ds {
		if d.GetConv() == conv {
			return d
		}
	}
	return nil
}
