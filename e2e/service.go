package main

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/clients/ingressclient"
	"github.com/plsenp/linkx/internal/deliver"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

const (
	serviceConv = "g:e2e-svc"
	// uidBot 不在网关的令牌表里:bot 没有长连接,它是纯服务端身份。
	// 这一点本身就是断言的一部分 —— 它在 conv_member 里只是一行记录。
	//
	// 1004 而不是 1003:1003 是 carol(网关令牌表里的普通用户,用于
	// "非成员"类断言)。同一个 uid 在两个套件里扮演两个角色,一旦有人
	// 把两个套件拼在一起跑,就会得到"bot 是群成员但 carol 不是"这种
	// 自相矛盾的世界。
	uidBot = 1004

	// 与 core.json / ingress.json 的 auth.callers 保持一致。
	botCaller  = "bot"
	botToken   = "tk-bot"
	callCaller = "call"
	callToken  = "tk-call"
)

// runService 验 P5 的两条路径:bot 发消息、通话服务写通话记录。
//
// 它们共用 SendAsService,所以真正要验的是**授权模型**而不是两条 RPC:
//   - 绑了 uid 的调用方只能以自己发言(bot)
//   - 没绑 uid 的调用方被内容类型限死(通话服务只能写 call)
//   - 其余令牌(网关)连这个方法都调不到
//
// 前两条是「能做什么」,第三条是「谁能进来」。只验第一条的话,把白名单
// 配成 "*" 也能全绿。
func runService() bool {
	before := failed
	ctx := context.Background()

	// ---- 1. 建群,把 alice / bob / bot 都加进去 ----
	conn, err := grpc.NewClient(coreAddr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(callerE2E, callerToken)...)...)
	if err != nil {
		fail("dial core: %v", err)
		return false
	}
	defer conn.Close()
	conv := convv1.NewConvServiceClient(conn)

	if _, err := conv.CreateConv(ctx, &convv1.CreateConvRequest{ConvId: serviceConv, OwnerUid: uidAlice}); err != nil {
		fail("建群: %v", err)
		return false
	}
	for _, u := range []int64{uidBob, uidBot} {
		if _, err := conv.AddMember(ctx, &convv1.AddMemberRequest{
			ConvId: serviceConv, ActorUid: uidAlice, Uid: u,
		}); err != nil {
			fail("加成员 %d: %v", u, err)
			return false
		}
	}
	ok("建群 %s,alice / bob / bot 都在里面", serviceConv)

	// ---- 2. 两个客户端上网关,确认推送 ----
	alice, err := dial(gatewayAddr)
	if err != nil {
		fail("连接网关(alice): %v", err)
		return false
	}
	defer alice.Close()
	alice.auth(tkAlice, "svc-a")

	bob, err := dial(gatewayAddr)
	if err != nil {
		fail("连接网关(bob): %v", err)
		return false
	}
	defer bob.Close()
	bob.auth(tkBob, "svc-b")

	// 建群与加人产生的事件先把推送队列清掉,后面的断言只关心新消息。
	alice.drain(500 * time.Millisecond)
	bob.drain(500 * time.Millisecond)

	// ---- 3. bot 发消息:以 1003 的身份,note 群里的人是能看见的 ----
	bot, err := ingressclient.Dial(coreAddr, caller.DialOptions(botCaller, botToken)...)
	if err != nil {
		fail("bot 连接 ingress: %v", err)
		return false
	}
	defer bot.Close()

	botBody := textContent("我是机器人")
	res, err := bot.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidBot, Device: "bot-1", Conv: serviceConv, Cmid: "svc-bot-1", Body: botBody,
	})
	if err != nil {
		fail("bot 发消息: %v", err)
		return false
	}
	if res.Busi != nil {
		fail("bot 发消息被业务拒绝: %v", res.Busi)
		return false
	}
	ok("bot 以 %d 发消息,seq=%d", uidBot, res.Seq)

	// 推送必须到真人客户端,sender 是 bot 而不是「服务端」。
	p := bob.expectPush(serviceConv, 3*time.Second)
	if p.GetSeq() != res.Seq {
		fail("bob 收到的 seq=%d, want %d", p.GetSeq(), res.Seq)
	} else {
		ok("bob 收到 bot 的消息 seq=%d", p.GetSeq())
	}

	// ---- 4. 通话记录:以发起人的身份写一条 Content.call ----
	//
	// 这条记录是服务端构造的(用户在通话,没人在打字),所以它的 sender
	// 必须由 as_uid 决定,而不是由「谁在调这个接口」决定。
	callSvc, err := ingressclient.Dial(coreAddr, caller.DialOptions(callCaller, callToken)...)
	if err != nil {
		fail("通话服务连接 ingress: %v", err)
		return false
	}
	defer callSvc.Close()

	callID := "call-e2e-1"
	callRes, err := callSvc.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidAlice, Conv: serviceConv,
		// cmid 用 call_id:一次通话只该有一条记录,而通话服务的重发是常态。
		Cmid: callID,
		Body: callContent(callID, msgv1.CallMedia_CALL_MEDIA_VIDEO,
			msgv1.CallResult_CALL_RESULT_COMPLETED, 61000, []int64{uidAlice, uidBob, uidBot}),
	})
	if err != nil {
		fail("写通话记录: %v", err)
		return false
	}
	if callRes.Busi != nil {
		fail("通话记录被业务拒绝: %v", callRes.Busi)
		return false
	}
	ok("通话记录以 alice(%d) 身份写入,seq=%d", uidAlice, callRes.Seq)

	cp := bob.expectPush(serviceConv, 3*time.Second)
	if cp.GetConv() != serviceConv {
		fail("通话推送 conv=%q", cp.GetConv())
		return false
	}
	if c := decodeCall(cp.GetBody()); c == nil {
		fail("推送正文不是 Content.call")
	} else if c.GetCallId() != callID || c.GetDurationMs() != 61000 ||
		len(c.GetParticipants()) != 3 {
		fail("通话记录内容不对: %+v", c)
	} else {
		ok("对端收到通话记录:call_id=%s, 时长 %dms, 参与者 3 人",
			c.GetCallId(), c.GetDurationMs())
	}

	// 幂等:同一个 call_id 重发,不得产生第二条记录。
	again, err := callSvc.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidAlice, Conv: serviceConv, Cmid: callID,
		Body: callContent(callID, msgv1.CallMedia_CALL_MEDIA_VIDEO,
			msgv1.CallResult_CALL_RESULT_COMPLETED, 61000, []int64{uidAlice, uidBob, uidBot}),
	})
	if err != nil {
		fail("重发通话记录: %v", err)
		return false
	}
	if again.Seq != callRes.Seq || !again.Dup {
		fail("同 call_id 重发得到 seq=%d dup=%v, want %d true", again.Seq, again.Dup, callRes.Seq)
	} else {
		ok("同 call_id 重发命中幂等(seq=%d)", again.Seq)
	}

	// ---- 4.5 单聊通话:会话不是群,走的是另一条校验分支 ----
	//
	// 单聊不落表(conv_id 里就是双方 uid),所以 Rules 对它用的是 ParsePair
	// 而不是查 conv_member。语音通话绝大多数是单聊,这一条不能只验群。
	pairRes, err := callSvc.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidAlice, Conv: "p:1001:1002", Cmid: "call-e2e-pair",
		Body: callContent("call-e2e-pair", msgv1.CallMedia_CALL_MEDIA_AUDIO,
			msgv1.CallResult_CALL_RESULT_COMPLETED, 32000, nil),
	})
	if err != nil {
		fail("单聊通话记录: %v", err)
		return false
	}
	if pairRes.Busi != nil {
		fail("单聊通话记录被业务拒绝: %v", pairRes.Busi)
		return false
	}
	ok("单聊通话记录写入成功,seq=%d", pairRes.Seq)

	// ---- 5. 边界一:bot 不能以别人的身份发言 ----
	//
	// 绑了 uid=1003 的调用方如果能把 as_uid 填成 1001,那「bot 就是一个
	// uid」这个设计立刻变成了「bot 能冒充任何人」。这是 P5 最要紧的一条。
	if _, err := bot.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidAlice, Conv: serviceConv, Cmid: "svc-impersonate",
		Body: textContent("我是 alice"),
	}); status.Code(err) != codes.PermissionDenied {
		fail("bot 冒充 alice 得到 %v, want PermissionDenied", status.Code(err))
	} else {
		ok("bot 不能以别人的 uid 发言(PermissionDenied)")
	}

	// ---- 6. 边界二:通话服务不能写文本 ----
	//
	// 内容白名单不是「顺便收紧」:通话服务的 as_uid 是任意的,如果内容也
	// 任意,那它就是一个「能冒充任何人发任何消息」的万能令牌。
	if _, err := callSvc.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidAlice, Conv: serviceConv, Cmid: "svc-call-text",
		Body: textContent("通话服务不该能发文本"),
	}); status.Code(err) != codes.PermissionDenied {
		fail("通话服务发文本得到 %v, want PermissionDenied", status.Code(err))
	} else {
		ok("通话服务写不了 text(PermissionDenied)")
	}

	// ---- 7. 边界三:网关的令牌调不到这个方法 ----
	//
	// 用一条独立的连接:身份挂在连接上,换身份就得换连接 —— 这也是
	// caller.DialOptions 的设计意图(漏传一个 RPC 就是一次无声的越权)。
	//
	// 网关能以任意 uid 调 Send,但那是因为它的 allow 里写了 Send。
	// SendAsService 不在里面 —— 白名单是按方法授的,不是按服务授的。
	gw, err := ingressclient.Dial(coreAddr, caller.DialOptions("gateway", gatewayToken)...)
	if err != nil {
		fail("网关身份连接 ingress: %v", err)
		return false
	}
	defer gw.Close()
	if _, err := gw.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidAlice, Conv: serviceConv, Cmid: "svc-gw", Body: textContent("x"),
	}); status.Code(err) != codes.PermissionDenied {
		fail("网关令牌调 SendAsService 得到 %v, want PermissionDenied", status.Code(err))
	} else {
		ok("网关的令牌调不到 SendAsService(白名单按方法授)")
	}

	// ---- 8. bot 不在的群发不进去 ----
	//
	// 它走的是同一个 Validator:bot 在 conv_member 里就是一行普通记录。
	// 如果这里放行了,说明给 bot 开了特例 —— 而那正是「不引入 is_bot
	// 字段」这个取舍的前提条件。
	otherConv := "g:e2e-svc-other"
	if _, err := conv.CreateConv(ctx, &convv1.CreateConvRequest{ConvId: otherConv, OwnerUid: uidAlice}); err != nil {
		fail("建第二个群: %v", err)
		return false
	}
	res, err = bot.SendAsService(ctx, deliver.ServiceSend{
		AsUID: uidBot, Conv: otherConv, Cmid: "svc-bot-other", Body: textContent("不在群里"),
	})
	if err != nil {
		fail("bot 往非成员群发消息: %v", err)
		return false
	}
	if res.Busi == nil || res.Busi.Code != int32(gatewayv1.ErrorCode_ERROR_CODE_NOT_IN_GROUP) {
		fail("bot 往非成员群发消息得到 %+v, want NOT_IN_GROUP", res.Busi)
	} else {
		ok("bot 不在群里就发不进去(与普通成员同一套校验)")
	}

	return failed == before
}

func textContent(s string) []byte {
	b, err := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: s}},
	})
	if err != nil {
		panic(err)
	}
	return b
}

func callContent(id string, m msgv1.CallMedia, r msgv1.CallResult, dur int64, parts []int64) []byte {
	b, err := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Call{Call: &msgv1.Call{
			Media: m, Result: r, DurationMs: dur, CallId: id, Participants: parts,
		}},
	})
	if err != nil {
		panic(err)
	}
	return b
}

// decodeCall 把推送正文解成 Content.call。解不出来返回 nil。
func decodeCall(body []byte) *msgv1.Call {
	var c msgv1.Content
	if err := proto.Unmarshal(body, &c); err != nil {
		return nil
	}
	return c.GetCall()
}
