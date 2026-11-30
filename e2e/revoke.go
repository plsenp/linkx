package main

import (
	"os"
	"time"

	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// revokeConv 用单聊:撤回的判定只看「这条是不是你的、在不在窗口内」,
// 与会话类型无关,而单聊不需要建群。
const revokeConv = "p:1001:1002"

// runRevoke 验证撤回的完整链路:帧 → ingress → 定序 → 落库 → 推送 → 历史。
//
// 它验的核心是一条**架构性质**:撤回是往流里追加一条 kind="revoke" 的记录,
// 被撤回的那一行一个字都不改。所以断言分两半 ——
//   - 撤回之后,原文仍在流里原样返回(不是被删了、也不是被清空了);
//   - 流里多了一条引用它的记录,客户端据此合并。
//
// 第二半是「为什么不能改写」的直接证据:改写在热区能做,归档之后做不到,
// 而「不改写又返回原文」就是数据泄露。
//
// 前提:先跑 reset.sh,且 ingress/core 的 revoke_window 很短(见 core-revoke.json
// 的 5s)—— 过期用例靠等,不能真等两分钟。
func runRevoke() bool {
	before := failed

	alice, err := dial(gatewayAddr)
	if err != nil {
		fail("revoke 连接网关: %v", err)
		return false
	}
	defer alice.Close()
	alice.auth(tkAlice, "rv-a")

	bob, err := dial(gatewayAddr)
	if err != nil {
		fail("revoke 连接网关(bob): %v", err)
		return false
	}
	defer bob.Close()
	bob.auth(tkBob, "rv-b")

	// 1. 发一条,再撤回。「发完立刻撤」是主要用法,也是「ack 只表示已定序、
	//    落库是另一个消费者」这个时序最容易咬人的地方 —— 撤回的判定要读库,
	//    而那一刻库里可能还没有这行。
	msgSeq := alice.sendMsg(revokeConv, "rv-msg-1", []byte("撤回了"))
	revSeq, dup := alice.revoke(revokeConv, "rv-1", msgSeq)
	if dup {
		fail("第一次撤回被判成重复")
	}
	if revSeq <= msgSeq {
		fail("撤回记录的 seq=%d 不大于被撤回的 seq=%d", revSeq, msgSeq)
	} else {
		ok("发完立刻撤回成功:msg=%d revoke=%d", msgSeq, revSeq)
	}

	// 2. 撤回记录被推送,正文由服务端构造(target_sender 只有库里有)。
	p := alice.expectPushKind(revokeConv, "revoke", 5*time.Second)
	if p.GetSeq() != revSeq {
		fail("推送 seq=%d, want %d", p.GetSeq(), revSeq)
	} else if rv := revokeBody(p.GetBody()); rv == nil {
		fail("推送 body 不是 Revoke")
	} else if rv.GetTargetSeq() != msgSeq || rv.GetTargetSender() != uidAlice {
		fail("推送 body = %+v, want target=%d sender=%d", rv, msgSeq, uidAlice)
	} else {
		ok("推送带 kind=revoke,target_seq=%d target_sender=%d", rv.GetTargetSeq(), rv.GetTargetSender())
	}

	// 3. 对端也收到。撤回和普通消息走同一条扇出路径 —— 没有「只有发送者
	//    能看见撤回」这种半成品状态。
	pb := bob.expectPushKind(revokeConv, "revoke", 5*time.Second)
	if rv := revokeBody(pb.GetBody()); rv == nil || rv.GetTargetSeq() != msgSeq {
		fail("对端收到的撤回 body = %v", pb.GetBody())
	} else {
		ok("对端收到同一条撤回(seq=%d)", pb.GetSeq())
	}

	// 4. 别人的消息撤不回。这是 P3 的边界:撤回自己的不需要鉴权,
	//    撤回别人的要服务端身份,那是 P4。
	if code := bob.revokeErr(revokeConv, "rv-2", msgSeq); code != gatewayv1.ErrorCode_ERROR_CODE_REVOKE_DENIED {
		fail("撤回别人的消息返回 %v, want REVOKE_DENIED", code)
	} else {
		ok("撤回别人的消息被拒(REVOKE_DENIED)")
	}

	// 5. 同 cmid 重发拿回同一个 seq:撤回也要幂等,否则一次超时重试
	//    会在流里留下两条撤回。这条必须排在「等窗口过期」之前 ——
	//    幂等发生在 sequencer,而窗口校验发生在它之前,过期了就轮不到去重。
	if again, isDup := alice.revoke(revokeConv, "rv-1", msgSeq); again != revSeq || !isDup {
		fail("同 cmid 重发拿到 seq=%d dup=%v, want %d true", again, isDup, revSeq)
	} else {
		ok("同 cmid 重发命中幂等(seq=%d)", again)
	}

	// 6. 不存在的 seq 是**可重试**,不是业务拒绝。
	//
	//    这不是懒:从 (conv, seq) 这一个查询里,「还没落库」和「从来没有过」
	//    在数据上不可区分。按拒绝处理会让「发完立刻撤」随机失败(那正是
	//    最主要用法),所以只能按可重试处理,由客户端的重试预算兜底。
	//    代价是客户端编一个 seq 会一直重试到放弃 —— 一则它本来就拿不到
	//    不存在的 seq,二则每次重试只是一次点查。
	if code := alice.revokeErr(revokeConv, "rv-3", 999999); code != gatewayv1.ErrorCode_ERROR_CODE_TIMEOUT {
		fail("撤回不存在的 seq 返回 %v, want TIMEOUT(可重试)", code)
	} else {
		ok("撤回不存在的 seq 按可重试处理(不谎报「不能撤回」)")
	}

	// 7. 历史里两条都在:原文原样保留,撤回是**追加**的记录。
	hist := alice.historyUntil(revokeConv, 2, 10*time.Second)
	var (
		orig *historyv1.Message
		rev  *historyv1.Message
	)
	for _, m := range hist.GetMsgs() {
		switch {
		case m.GetSeq() == msgSeq:
			orig = m
		case m.GetSeq() == revSeq:
			rev = m
		}
	}
	if orig == nil {
		fail("历史里找不到原文 seq=%d", msgSeq)
	} else if got := textOf(orig.GetBody()); got != "撤回了" {
		fail("原文被改写了: %q", got)
	} else if orig.GetKind() != "" {
		fail("原文的 kind 变成了 %q", orig.GetKind())
	} else {
		ok("原文原样保留(未被删除、未被清空)")
	}
	if rev == nil {
		fail("历史里找不到撤回记录 seq=%d", revSeq)
	} else if rv := revokeBody(rev.GetBody()); rv == nil || rv.GetTargetSeq() != msgSeq {
		fail("历史里的撤回 body = %v", rev.GetBody())
	} else if rev.GetKind() != "revoke" {
		fail("撤回记录的 kind = %q", rev.GetKind())
	} else {
		ok("历史里撤回记录指向原文(kind=revoke, target_seq=%d)", rv.GetTargetSeq())
	}

	// 8. 超出窗口。等待时长必须跟随服务端配置的 revoke_window:
	//    默认配置是 2m(方便开发),跑本套件时把 core/ingress 的 revoke_window
	//    临时改成 5s,或用 LINKX_REVOKE_WINDOW 显式告诉本用例该等多久。
	//    这条只能端到端验:判定的输入是消息的 ts,而 ts 由 sequencer 盖,
	//    单测里只能喂假时钟。
	window := 5 * time.Second
	if v := os.Getenv("LINKX_REVOKE_WINDOW"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			fail("LINKX_REVOKE_WINDOW=%q 不是合法时长: %v", v, err)
			return false
		}
		window = d
	}
	time.Sleep(window + time.Second)
	if code := alice.revokeErr(revokeConv, "rv-4", msgSeq); code != gatewayv1.ErrorCode_ERROR_CODE_REVOKE_EXPIRED {
		fail("超过窗口后撤回返回 %v, want REVOKE_EXPIRED", code)
	} else {
		ok("超过窗口后撤回被拒(REVOKE_EXPIRED)")
	}

	return failed == before
}

func revokeBody(b []byte) *msgv1.Revoke {
	var rv msgv1.Revoke
	if err := proto.Unmarshal(b, &rv); err != nil {
		return nil
	}
	return &rv
}
