package main

import (
	"context"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/clients/ingressclient"
	"github.com/plsenp/linkx/internal/deliver"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// adminConv 与 revoke 套件一样用单聊:后台撤回的判定只看目标行,
// 与会话类型无关,而单聊不需要建群。
const adminConv = "p:1001:1002"

// 与 core.json / ingress.json 的 auth.callers 保持一致。
const (
	adminCaller  = "admin"
	adminToken   = "tk-admin"
	gatewayToken = "tk-gateway"
	adminUID     = 9001
)

// runAdmin 验「只有管理后台能撤回别人的消息」这条边界。
//
// 它分成两半,缺一不可:
//   - **权限**:管理端能撤,网关不能,不带令牌更不能。少了这半,「能撤」
//     这件事本身没有意义 —— 任何人能撤等于没有人能撤。
//   - **语义**:被撤的消息原文仍在流里,多出来的是一条 mode=MODERATION 的
//     记录,带 reason 与 case_ref。客户端据此显示「该消息已被移除」。
//
// 前提:先跑 reset.sh。
func runAdmin() bool {
	before := failed

	alice, err := dial(gatewayAddr)
	if err != nil {
		fail("admin 连接网关: %v", err)
		return false
	}
	defer alice.Close()
	alice.auth(tkAlice, "ad-a")

	bob, err := dial(gatewayAddr)
	if err != nil {
		fail("admin 连接网关(bob): %v", err)
		return false
	}
	defer bob.Close()
	bob.auth(tkBob, "ad-b")

	// 1. 一条「被举报」的消息。它由 alice 发出,后台要撤的是**别人**的消息。
	msgSeq := alice.sendMsg(adminConv, "ad-msg-1", []byte("违规内容"))

	// 2. 管理端撤回。
	admin, err := ingressclient.Dial(coreAddr, caller.DialOptions(adminCaller, adminToken)...)
	if err != nil {
		fail("admin 连接 ingress: %v", err)
		return false
	}
	defer admin.Close()

	res, err := admin.AdminRevoke(context.Background(), deliver.AdminRevoke{
		Conv:        adminConv,
		TargetSeq:   msgSeq,
		OperatorUID: adminUID,
		Cmid:        "mod-1",
		Reason:      "abuse",
		CaseRef:     "case-7",
	})
	if err != nil {
		fail("后台撤回: %v", err)
		return false
	}
	if res.Busi != nil {
		fail("后台撤回被拒: %v %s", gatewayv1.ErrorCode(res.Busi.Code), res.Busi.Msg)
		return false
	}
	revSeq := res.Seq
	if revSeq <= msgSeq {
		fail("撤回记录的 seq=%d 不大于被撤回的 seq=%d", revSeq, msgSeq)
	} else {
		ok("后台撤回了别人的消息:msg=%d revoke=%d", msgSeq, revSeq)
	}

	// 3. 推送:发送者与接收者都收到,body 是 MODERATION 且审计字段原样。
	p := alice.expectPushKind(adminConv, "revoke", 5*time.Second)
	rv := revokeBody(p.GetBody())
	if rv == nil {
		fail("推送 body 不是 Revoke")
	} else if rv.GetMode() != msgv1.RevokeMode_REVOKE_MODE_MODERATION {
		fail("mode = %v, want MODERATION", rv.GetMode())
	} else if rv.GetTargetSeq() != msgSeq || rv.GetTargetSender() != uidAlice {
		fail("body = %+v, want target=%d sender=%d", rv, msgSeq, uidAlice)
	} else if rv.GetReason() != "abuse" || rv.GetCaseRef() != "case-7" {
		fail("审计字段没进流: %+v", rv)
	} else {
		ok("被处理方收到 mode=MODERATION(reason=%s case=%s)", rv.GetReason(), rv.GetCaseRef())
	}

	// 记录的 sender 是操作人,原发送者由 target_sender 表达。
	if p.GetSender() != "9001" {
		fail("记录的 sender=%q, want 操作人 9001", p.GetSender())
	} else {
		ok("记录的 sender 是操作人,原发送者在 target_sender")
	}

	pb := bob.expectPushKind(adminConv, "revoke", 5*time.Second)
	if rv := revokeBody(pb.GetBody()); rv == nil || rv.GetTargetSeq() != msgSeq {
		fail("对端收到的撤回 body = %v", pb.GetBody())
	} else {
		ok("群内其他人收到同一条移除记录")
	}

	// 4. 历史:原文还在(没被删、没被清空),多一条 MODERATION 记录。
	hist := alice.historyUntil(adminConv, 2, 10*time.Second)
	var orig, mod *historyv1.Message
	for _, m := range hist.GetMsgs() {
		switch m.GetSeq() {
		case msgSeq:
			orig = m
		case revSeq:
			mod = m
		}
	}
	if orig == nil || textOf(orig.GetBody()) != "违规内容" {
		fail("原文没原样保留")
	} else if mod == nil {
		fail("历史里没有移除记录")
	} else if rv := revokeBody(mod.GetBody()); rv == nil ||
		rv.GetMode() != msgv1.RevokeMode_REVOKE_MODE_MODERATION {
		fail("历史里的移除记录 = %v", mod.GetBody())
	} else {
		ok("原文仍在流里,移除记录指向它(mode=MODERATION)")
	}

	// 5. 同 cmid 重发:幂等。后台的重试不该在流里留两条移除记录。
	again, err := admin.AdminRevoke(context.Background(), deliver.AdminRevoke{
		Conv: adminConv, TargetSeq: msgSeq, OperatorUID: adminUID,
		Cmid: "mod-1", Reason: "abuse", CaseRef: "case-7",
	})
	if err != nil {
		fail("重发后台撤回: %v", err)
	} else if again.Seq != revSeq || !again.Dup {
		fail("同 cmid 重发拿到 seq=%d dup=%v, want %d true", again.Seq, again.Dup, revSeq)
	} else {
		ok("同 cmid 重发命中幂等(seq=%d)", again.Seq)
	}

	// 6. 目标不存在(或已归档):业务拒绝,不是超时。
	res, err = admin.AdminRevoke(context.Background(), deliver.AdminRevoke{
		Conv: adminConv, TargetSeq: 999999, OperatorUID: adminUID, Cmid: "mod-2",
	})
	if err != nil {
		fail("撤回不存在的 seq 返回了 gRPC 错误: %v", err)
	} else if res.Busi == nil || res.Busi.Code != int32(gatewayv1.ErrorCode_ERROR_CODE_NOT_FOUND) {
		fail("撤回不存在的 seq 应当报 NOT_FOUND,拿到 %+v", res)
	} else {
		ok("不在热区的目标按 NOT_FOUND 拒绝(不假装成功)")
	}

	// 7. 边界一:网关的令牌调不动这条 RPC。
	gw, err := ingressclient.Dial(coreAddr, caller.DialOptions("gateway", gatewayToken)...)
	if err != nil {
		fail("gateway 身份连接: %v", err)
		return false
	}
	defer gw.Close()
	if _, err := gw.AdminRevoke(context.Background(), deliver.AdminRevoke{
		Conv: adminConv, TargetSeq: msgSeq, OperatorUID: adminUID, Cmid: "mod-3",
	}); status.Code(err) != codes.PermissionDenied {
		fail("网关令牌调 AdminRevoke 返回 %v, want PermissionDenied", status.Code(err))
	} else {
		ok("网关的令牌调不动后台撤回(PermissionDenied)")
	}

	// 8. 边界二:管理端也发不了消息 —— 白名单是双向的,不是「管理端什么都能干」。
	adm, err := ingressclient.Dial(coreAddr, caller.DialOptions(adminCaller, adminToken)...)
	if err != nil {
		fail("admin 身份连接: %v", err)
		return false
	}
	defer adm.Close()
	if _, err := adm.Send(context.Background(), deliver.Outbound{
		Conv: adminConv, Sender: "9001", Cmid: "x", Body: textBody([]byte("x")),
	}); status.Code(err) != codes.PermissionDenied {
		fail("管理端令牌能发消息(%v),白名单没起作用", status.Code(err))
	} else {
		ok("管理端的令牌也发不了消息(白名单是双向的)")
	}

	// 9. 边界三:不带任何凭据 —— 连「你是谁」都答不上来。
	anon, err := ingressclient.Dial(coreAddr)
	if err != nil {
		fail("匿名连接: %v", err)
		return false
	}
	defer anon.Close()
	if _, err := anon.AdminRevoke(context.Background(), deliver.AdminRevoke{
		Conv: adminConv, TargetSeq: msgSeq, OperatorUID: adminUID, Cmid: "mod-4",
	}); status.Code(err) != codes.Unauthenticated {
		fail("无凭据调 AdminRevoke 返回 %v, want Unauthenticated", status.Code(err))
	} else {
		ok("无凭据调后台撤回被拒(Unauthenticated)")
	}

	return failed == before
}
