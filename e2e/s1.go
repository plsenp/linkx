// S1 客户端能力的端到端验证:群资料、群成员列表、用户资料。
//
// 这三条命令是 2026-11-26 新增的(CMD_CONV_MEMBERS / CMD_PROFILES /
// ConvOp.update_info),单测只能验"本地翻译对不对";这里验的是
// **客户端帧 → 网关 → 服务端 → 回到客户端** 整条链路,以及权限边界。
package main

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/plsenp/linkx/internal/caller"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	profilev1 "github.com/plsenp/linkx/proto/linkx/profile/v1"
)

// createOpNamed 是带群名的建群操作(ConvOpCreate.name 是 2026-11-26 追加的)。
func createOpNamed(conv, name string) *gatewayv1.ConvOpRequest {
	return &gatewayv1.ConvOpRequest{Op: &gatewayv1.ConvOpRequest_Create{
		Create: &gatewayv1.ConvOpCreate{Conv: conv, Name: name},
	}}
}

// updateInfoOp 是改群资料的三个 optional 字段:没给的(nil)不改。
func updateInfoOp(conv string, name, avatar, announcement *string) *gatewayv1.ConvOpRequest {
	return &gatewayv1.ConvOpRequest{Op: &gatewayv1.ConvOpRequest_UpdateInfo{
		UpdateInfo: &gatewayv1.ConvOpUpdateInfo{
			Conv:         conv,
			Name:         name,
			Avatar:       avatar,
			Announcement: announcement,
		},
	}}
}

// runS1 验证 S1 新增的客户端命令。返回 false 表示有断言失败。
func runS1() bool {
	failed = 0
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// ---- 0. 先用服务端身份给两个人写资料(客户端只有读命令) ----
	conn, err := grpc.NewClient(coreAddr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(callerE2E, callerToken)...)...)
	if err != nil {
		fatal("s1: dial core", err)
	}
	defer conn.Close()

	prof := profilev1.NewProfileServiceClient(conn)
	_, err = prof.UpsertProfiles(ctx, &profilev1.UpsertProfilesRequest{
		Profiles: []*profilev1.Profile{
			{Uid: uidAlice, Name: "Alice", Avatar: "https://cdn/alice.png"},
			{Uid: uidBob, Name: "Bob", Avatar: "https://cdn/bob.png"},
		},
	})
	if err != nil {
		fail("gRPC UpsertProfiles 失败: %v", err)
		return false
	}
	ok("gRPC UpsertProfiles 写入 alice/bob 资料")

	alice := mustLogin(tkAlice, "web")
	defer alice.Close()
	bob := mustLogin(tkBob, "web")
	defer bob.Close()
	carol := mustLogin(tkCarol, "web")
	defer carol.Close()

	// ---- 1. 客户端协议建群,带上群名 ----
	const convID = "g:s1-caps"
	alice.convOp(createOpNamed(convID, "S1 项目组"))
	ok("客户端协议建群(ConvOpCreate.name)")

	d := findDialog(alice.dialogs(), convID)
	if d == nil || d.GetName() != "S1 项目组" {
		fail("新建群的 Dialogs.name = %q, want \"S1 项目组\"", d.GetName())
	} else {
		ok("Dialogs 返回群名(建群时写入)")
	}

	alice.convOp(addOp(convID, uidBob))
	if ce := bob.expectConvEvent(convID, time.Second); ce.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED {
		fail("bob 入群事件 = %v", ce.GetType())
	} else {
		ok("bob 入群")
	}

	// ---- 2. 改群资料:群主可以 ----
	newName := "S1 项目组(改名)"
	ann := "本周五下午三点评审"
	alice.convOp(updateInfoOp(convID, &newName, nil, &ann))
	if d := findDialog(bob.dialogs(), convID); d == nil || d.GetName() != newName {
		fail("改名后 bob 的 Dialogs.name = %q, want %q", d.GetName(), newName)
	} else {
		ok("改名后另一个成员的 Dialogs 也看到新名字")
	}

	// ---- 3. 改群资料:普通成员被拒 ----
	if code := bob.convOpErr(updateInfoOp(convID, &newName, nil, nil)); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("普通成员改名 = %v, want FORBIDDEN", code)
	} else {
		ok("普通成员改名被拒(FORBIDDEN)")
	}

	// ---- 4. 群成员列表 ----
	m := alice.convMembers(convID, false)
	if len(m.GetMembers()) != 2 {
		fail("alice 拉成员 = %d 人, want 2", len(m.GetMembers()))
	} else {
		ok("群主拉到 2 个成员")
	}
	if info := m.GetInfo(); info.GetName() != newName || info.GetMemberCount() != 2 || info.GetOwnerUid() != uidAlice {
		fail("群资料 = name=%q count=%d owner=%d", info.GetName(), info.GetMemberCount(), info.GetOwnerUid())
	} else {
		ok("成员列表顺带返回群资料(name/count/owner)")
	}
	if bm := bob.convMembers(convID, false); len(bm.GetMembers()) != 2 {
		fail("bob 拉成员 = %d 人, want 2", len(bm.GetMembers()))
	} else {
		ok("普通成员也能看成员列表")
	}

	// ---- 5. 群成员列表:非成员被拒 ----
	if code := carol.convMembersErr(convID); code != gatewayv1.ErrorCode_ERROR_CODE_FORBIDDEN {
		fail("非成员拉成员 = %v, want FORBIDDEN", code)
	} else {
		ok("非成员拉成员列表被拒(FORBIDDEN)")
	}

	// ---- 6. 用户资料批量查询 ----
	p := alice.profiles([]int64{uidAlice, uidBob})
	if len(p.GetProfiles()) != 2 {
		fail("profiles 返回 %d 条, want 2", len(p.GetProfiles()))
	} else if p.GetProfiles()[0].GetName() != "Alice" || p.GetProfiles()[1].GetAvatar() != "https://cdn/bob.png" {
		fail("profiles 内容不对: %v", p.GetProfiles())
	} else {
		ok("CMD_PROFILES 批量拿到 Alice/Bob 的昵称与头像")
	}

	// 没同步过的 uid 不返回,而不是报错。
	if p := alice.profiles([]int64{uidAlice, uidCarol}); len(p.GetProfiles()) != 1 {
		fail("未知 uid 应被跳过,返回 %d 条", len(p.GetProfiles()))
	} else {
		ok("未同步过的 uid 不出现在结果里")
	}

	// 空请求回空结果(不是错误)。
	if p := alice.profiles(nil); len(p.GetProfiles()) != 0 {
		fail("空 uids 返回 %d 条, want 0", len(p.GetProfiles()))
	} else {
		ok("空 uids 返回空结果")
	}

	// ---- 7. 参数校验 ----
	if code := alice.convMembersErr(""); code != gatewayv1.ErrorCode_ERROR_CODE_BAD_REQUEST {
		fail("空 conv 拉成员 = %v, want BAD_REQUEST", code)
	} else {
		ok("空 conv 被拒(BAD_REQUEST)")
	}

	// 群不存在:网关把 NotFound 映射成 NOT_FOUND。
	alice.drain(200 * time.Millisecond)
	if code := alice.convMembersErr("g:不存在的群"); code == gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED {
		fail("不存在的群应该回错误帧")
	} else {
		ok("不存在的群拉成员被拒(%v)", code)
	}

	// 清理:解散群,避免影响下一轮(下一轮 reset.sh 会清,但单独重跑时干净些)。
	alice.convOp(dissolveOp(convID))
	ok("解散测试群")

	if failed > 0 {
		fail("S1 套件共 %d 条失败", failed)
		return false
	}
	return true
}

// mustLogin 拨号并认证,失败直接退出(前置条件不满足时后面的断言没有意义)。
func mustLogin(token, device string) *client {
	c, err := dial(gatewayAddr)
	if err != nil {
		fatal("s1: dial gateway", err)
	}
	c.auth(token, device)
	return c
}
