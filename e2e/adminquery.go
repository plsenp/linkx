package main

// 管理查询(AdminService)的用例:后台不直连 PG,靠这组 RPC 看数据。
//
// 它是只读的,断言的是「前面用例制造的数据能被查到」—— 所以挂在
// 套件最末尾,查的是全程累积的会话与消息。与 runAdmin(后台撤回,
// caller 白名单体系)是两个东西:那边验的是「管理端能写」,这边验
// 的是「后台能读」。
//
// 鉴权模型与 caller 白名单也不同:caller 白名单按调用方身份放行
// (admin 的令牌能调 AdminRevoke、gateway 的不能);AdminService 的
// 边界是静态密钥 + 独立端口。两套边界并存的原因写在 admin 包的
// 注释里:写操作的调用方是内部服务,读操作的调用方是后台系统。

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	adminv1 "github.com/plsenp/linkx/proto/linkx/admin/v1"
)

const (
	adminQueryAddr  = "127.0.0.1:9290"
	adminQueryToken = "e2e-admin-secret" // 与 core.json 的 admin_token 一致
)

func adminQueryClient() adminv1.AdminServiceClient {
	conn, err := grpc.NewClient(adminQueryAddr, []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}...)
	if err != nil {
		fatal("dial admin query", err)
	}
	return adminv1.NewAdminServiceClient(conn)
}

func adminQueryCtx() context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = cancel // 进程生命周期兜底
	return metadata.AppendToOutgoingContext(ctx, "x-admin-token", adminQueryToken)
}

func runAdminQuery() {
	fmt.Println("---- 管理查询:后台不直连 PG ----")

	cl := adminQueryClient()

	// 1. GetConv:主群的元信息。成员数与 last_seq 是下界断言 ——
	// 前面用例的进出群与发消息次数会变,但方向只会增加。
	gc, err := cl.GetConv(adminQueryCtx(), &adminv1.GetConvRequest{Conv: convID})
	if err != nil {
		fail("admin get conv: %v", err)
		return
	}
	if gc.GetConvId() != convID || gc.GetState() != 1 {
		fail("admin get conv = %+v", gc)
		return
	}
	if gc.GetLastSeq() < 3 {
		fail("admin get conv last_seq = %d, 前面的用例至少发过 3 条", gc.GetLastSeq())
		return
	}
	if gc.GetCurrentMembers() < 2 {
		fail("admin get conv members = %d, 媒体段后 alice/bob 至少都在群", gc.GetCurrentMembers())
		return
	}
	ok("GetConv:state=%d members=%d last_seq=%d",
		gc.GetState(), gc.GetCurrentMembers(), gc.GetLastSeq())

	// 2. ListMembers:alice 在群;媒体段把 bob 加回群了,他也在。
	lm, err := cl.ListMembers(adminQueryCtx(), &adminv1.ListMembersRequest{Conv: convID})
	if err != nil {
		fail("admin list members: %v", err)
		return
	}
	aliceRow, bobRow := false, false
	for _, m := range lm.GetMembers() {
		switch {
		case m.GetUid() == uidAlice && m.GetState() == 1:
			aliceRow = true
		case m.GetUid() == uidBob && m.GetState() == 1:
			bobRow = true
		}
	}
	if !aliceRow || !bobRow {
		fail("成员表缺人: alice=%v bob=%v (%d 行)", aliceRow, bobRow, len(lm.GetMembers()))
		return
	}
	ok("ListMembers:alice/bob 都在群(共 %d 行,含历史进出群记录)", len(lm.GetMembers()))

	// 3. ListConvsOfUser:bob 至少在主群。
	lc, err := cl.ListConvsOfUser(adminQueryCtx(), &adminv1.ListConvsOfUserRequest{Uid: uidBob})
	if err != nil {
		fail("admin convs of bob: %v", err)
		return
	}
	inE2E := false
	for _, c := range lc.GetConvs() {
		if c.GetConvId() == convID {
			inE2E = true
		}
	}
	if !inE2E {
		fail("bob 的会话列表里没有 %s: %v", convID, lc.GetConvs())
		return
	}
	ok("ListConvsOfUser:bob 在 %d 个会话", len(lc.GetConvs()))

	// 4. SearchMessages:按 sender 跨会话找 alice 的消息。
	// 结果必须带 conv 归属(字段是一等公民,靠过滤条件倒推归属
	// 在组合过滤下直接失效 —— 这是复用 history.Message 不行的原因)。
	sm, err := cl.SearchMessages(adminQueryCtx(), &adminv1.SearchMessagesRequest{
		Sender: uidAlice,
		Limit:  200,
	})
	if err != nil {
		fail("admin search: %v", err)
		return
	}
	if len(sm.GetMsgs()) == 0 {
		fail("alice 没检索到任何消息 —— 前面的用例发过不少")
		return
	}
	for _, m := range sm.GetMsgs() {
		if m.GetConv() == "" || m.GetSender() != uidAlice {
			fail("检索结果异常: conv=%q sender=%d", m.GetConv(), m.GetSender())
			return
		}
	}
	ok("SearchMessages(sender=%d):%d 条,全部带 conv 归属", uidAlice, len(sm.GetMsgs()))

	// 5. 游标翻页:limit=2 翻到头,与单次大页查询逐条对齐 ——
	// 不重(OFFSET 深翻页的重行)、不漏(中途插入不挤掉已读行)。
	page, err := cl.SearchMessages(adminQueryCtx(), &adminv1.SearchMessagesRequest{
		Conv:  convID,
		Limit: 2,
	})
	if err != nil {
		fail("admin search conv: %v", err)
		return
	}
	seen := map[string]bool{}
	pages := 0
	for {
		for _, m := range page.GetMsgs() {
			key := fmt.Sprintf("%d", m.GetSeq())
			if seen[key] {
				fail("翻页重复: seq=%s", key)
				return
			}
			seen[key] = true
		}
		nc := page.GetNextCursor()
		if nc == nil {
			break
		}
		pages++
		page, err = cl.SearchMessages(adminQueryCtx(), &adminv1.SearchMessagesRequest{
			Conv:   convID,
			Limit:  2,
			Cursor: nc,
		})
		if err != nil {
			fail("admin search page %d: %v", pages, err)
			return
		}
		if pages > 100 {
			fail("翻页死循环")
			return
		}
	}
	all, err := cl.SearchMessages(adminQueryCtx(), &adminv1.SearchMessagesRequest{Conv: convID, Limit: 500})
	if err != nil {
		fail("admin search all: %v", err)
		return
	}
	if len(all.GetMsgs()) != len(seen) {
		fail("游标翻页合计 %d 条 != 单次查询 %d 条", len(seen), len(all.GetMsgs()))
		return
	}
	ok("SearchMessages 游标翻页:%d 条 / %d 页,不重不漏(limit=2)", len(seen), pages+1)

	// 6. 组合过滤:conv + kind=conv_event,状态变更记录能单独查出来。
	se, err := cl.SearchMessages(adminQueryCtx(), &adminv1.SearchMessagesRequest{
		Conv: convID,
		Kind: "conv_event",
	})
	if err != nil {
		fail("admin search kind: %v", err)
		return
	}
	for _, m := range se.GetMsgs() {
		if m.GetKind() != "conv_event" {
			fail("kind 过滤失效: %+v", m)
			return
		}
	}
	ok("SearchMessages(conv+kind=conv_event):%d 条状态变更", len(se.GetMsgs()))

	// 7. 边界:无过滤拒绝;错密钥拒绝。
	_, err = cl.SearchMessages(adminQueryCtx(), &adminv1.SearchMessagesRequest{})
	if status.Code(err) != 3 { // InvalidArgument
		fail("无过滤的 search 返回 %v, want InvalidArgument", err)
		return
	}
	ok("无过滤的 search 被拒(InvalidArgument)")

	badCtx := metadata.AppendToOutgoingContext(context.Background(), "x-admin-token", "wrong")
	_, err = cl.GetConv(badCtx, &adminv1.GetConvRequest{Conv: convID})
	if status.Code(err) != 16 { // Unauthenticated
		fail("错密钥返回 %v, want Unauthenticated", err)
		return
	}
	ok("错密钥被拒(Unauthenticated)")
}
