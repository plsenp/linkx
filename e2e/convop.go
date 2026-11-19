// 会话管理协议(CMD_CONV_OP)的用例。
//
// 与主套件的建群不同:那是 gRPC 直连 ConvService,验的是服务端;这里全部
// 走网关帧,验的是「客户端协议真的通到 ConvService」。顺带覆盖两条只有
// 协议层才能验的纪律:
//
//   - actor 由网关填:客户端的请求里根本没有 actor 字段,冒充无处下手;
//   - 操作被受理(Result)与状态变化(conv_event 推送)是两条通道。
package main

import (
	"time"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

func runConvOps() {
	convID := "g:proto-e2e"
	d := time.Second

	a, err := dial(gatewayAddr)
	if err != nil {
		fatal("convops: alice dial", err)
	}
	defer a.Close()
	a.auth(tkAlice, "web")

	b, err := dial(gatewayAddr)
	if err != nil {
		fatal("convops: bob dial", err)
	}
	defer b.Close()
	b.auth(tkBob, "web")

	c, err := dial(gatewayAddr)
	if err != nil {
		fatal("convops: carol dial", err)
	}
	defer c.Close()
	c.auth(tkCarol, "web")

	// ---- 建群 ----
	a.convOp(createOp(convID))
	ok("alice 建群(协议,actor 由网关填)")

	// 重复建群:conv_id 是客户端生成的,「超时重试」会撞上自己刚建的那个。
	// 错误码单独一个,而不是笼统 BAD_REQUEST —— SDK 要用它区分「重试成功」。
	if code := a.convOpErr(createOp(convID)); code != gatewayv1.ErrorCode_ERROR_CODE_ALREADY_EXISTS {
		fail("重复建群 = %v, want ALREADY_EXISTS", code)
	} else {
		ok("重复建群回 ALREADY_EXISTS(重试撞上自己)")
	}

	// ---- 加人 ----
	a.convOp(addOp(convID, uidBob))
	// 事件推给全体成员:alice 是 actor 也收,bob 是 target 也收。
	if ce := b.expectConvEvent(convID, d); ce.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED || ce.GetActorUid() != uidAlice {
		fail("bob 的入群事件 = %v/%d, want JOINED/actor=%d", ce.GetType(), ce.GetActorUid(), uidAlice)
	} else {
		ok("bob 收到入群事件(actor=%d)", ce.GetActorUid())
	}
	a.expectConvEvent(convID, d)
	ok("操作者 alice 同样收到事件")

	// 成员关系立即生效:bob 能发消息。
	b.sendMsg(convID, "cm-1", []byte("hello from bob"))
	ok("bob 在群里发消息成功")

	// 重复加人:服务端幂等,不重复投事件。
	a.convOp(addOp(convID, uidBob))
	ok("重复加人幂等(不重复投事件)")

	// ---- 退群 ----
	b.convOp(removeOp(convID, uidBob))
	if ce := b.expectConvEvent(convID, d); ce.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_LEFT || ce.GetActorUid() != uidBob {
		fail("bob 的退群事件 = %v/%d, want LEFT/actor=self", ce.GetType(), ce.GetActorUid())
	} else {
		ok("bob 退群,自己收到 LEFT(actor=self)")
	}

	// 退群后发消息被拒。
	if code := b.sendMsgErr(convID, "cm-2", []byte("should fail")); code != gatewayv1.ErrorCode_ERROR_CODE_NOT_IN_GROUP {
		fail("退群后发消息 = %v, want NOT_IN_GROUP", code)
	} else {
		ok("退群后发消息被拒(NOT_IN_GROUP)")
	}

	// 非成员没有管理权限(bob 已退群,不是管理员)。
	if code := b.convOpErr(addOp(convID, uidCarol)); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("非成员加人 = %v, want FORBIDDEN", code)
	} else {
		ok("非成员加人被拒(FORBIDDEN)")
	}

	// ---- 权限边界 ----
	a.convOp(addOp(convID, uidCarol))
	c.expectConvEvent(convID, d) // carol 收到自己的 JOINED
	a.expectConvEvent(convID, d)

	// 普通成员不能踢群主:角色严格大于才能操作。
	if code := c.convOpErr(removeOp(convID, uidAlice)); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("成员踢群主 = %v, want FORBIDDEN", code)
	} else {
		ok("成员踢群主被拒(FORBIDDEN,角色不够)")
	}

	// 群主不能退群:先转让或解散,否则群失去所有者。
	if code := a.convOpErr(removeOp(convID, uidAlice)); code != gatewayv1.ErrorCode_ERROR_CODE_PRECONDITION {
		fail("群主退群 = %v, want PRECONDITION", code)
	} else {
		ok("群主退群被拒(PRECONDITION)")
	}

	// ---- 解散 ----
	a.convOp(dissolveOp(convID))
	if ce := c.expectConvEvent(convID, d); ce.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_DISSOLVED {
		fail("carol 的事件 = %v, want DISSOLVED", ce.GetType())
	} else {
		ok("解散后成员收到 DISSOLVED")
	}

	// 解散后发消息被拒:是会话没了,不是「你不在群里」。
	if code := a.sendMsgErr(convID, "cm-3", []byte("should fail")); code != gatewayv1.ErrorCode_ERROR_CODE_CONV_NOT_FOUND {
		fail("解散后发消息 = %v, want CONV_NOT_FOUND", code)
	} else {
		ok("解散后发消息被拒(CONV_NOT_FOUND)")
	}
}

// 四个操作的构造辅助。单独一个函数而不是在用例里展开结构体字面量:
// 用例读的是「谁对谁做了什么」,一层包装就能让它接近自然语言。
func createOp(conv string) *gatewayv1.ConvOpRequest {
	return &gatewayv1.ConvOpRequest{Op: &gatewayv1.ConvOpRequest_Create{Create: &gatewayv1.ConvOpCreate{Conv: conv}}}
}

func addOp(conv string, uid int64) *gatewayv1.ConvOpRequest {
	return &gatewayv1.ConvOpRequest{Op: &gatewayv1.ConvOpRequest_Add{Add: &gatewayv1.ConvOpAdd{Conv: conv, Uid: uid}}}
}

func removeOp(conv string, uid int64) *gatewayv1.ConvOpRequest {
	return &gatewayv1.ConvOpRequest{Op: &gatewayv1.ConvOpRequest_Remove{Remove: &gatewayv1.ConvOpRemove{Conv: conv, Uid: uid}}}
}

func dissolveOp(conv string) *gatewayv1.ConvOpRequest {
	return &gatewayv1.ConvOpRequest{Op: &gatewayv1.ConvOpRequest_Dissolve{Dissolve: &gatewayv1.ConvOpDissolve{Conv: conv}}}
}
