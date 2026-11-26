// 离线触达(S3 / L10)的端到端验证。
//
// 链路:客户端发消息 → Kafka → pusher 算出「谁离线」→ 发布 OfflineEvent
// 到 NATS(subject=pusher.OfflineSubject)→ 推送网关(这里是测试订阅者)。
//
// 验三件事:
//   - 收件人离线 → 事件到达,字段(uid/conv/seq/preview/sender/ts)正确;
//   - @ 了收件人 → mention=true(推送网关据此绕过免打扰);
//   - 收件人在线 → 不发事件(在线由网关自己推)。
//
// 需要 e2e 全栈(形态 A 或 B 都行),订阅 NATS 时必须早于发消息 ——
// NATS 不是 JetStream,只收订阅之后的消息。
package main

import (
	"context"
	"time"

	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/pusher"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
	offlinev1 "github.com/plsenp/linkx/proto/linkx/offline/v1"
)

const (
	natsURL      = "nats://127.0.0.1:54222"
	offlineConv  = "p:1001:1002" // alice(1001) ↔ bob(1002)
	offlineWait  = 5 * time.Second
	offlineQuiet = 400 * time.Millisecond // 用来断言"没有事件"
)

func runOfflinePush() bool {
	failed = 0
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	_ = ctx

	nc, err := nats.Connect(natsURL)
	if err != nil {
		fail("连 NATS: %v", err)
		return false
	}
	defer nc.Close()

	sub, err := nc.SubscribeSync(pusher.OfflineSubject)
	if err != nil {
		fail("订阅 %s: %v", pusher.OfflineSubject, err)
		return false
	}
	defer func() { _ = sub.Unsubscribe() }()

	// 订阅生效前不要发消息:NATS 不重放。
	if err := nc.Flush(); err != nil {
		fail("NATS flush: %v", err)
		return false
	}

	alice := mustLogin(tkAlice, "offline-alice")
	defer alice.Close()

	// ---- 1. bob 离线:发一条 @bob 的文本 ----
	seq1 := alice.sendMsgRaw(offlineConv, "offline-1", contentWithMention("@bob 看下这条", uidBob))
	ok("alice 发出 @bob 的消息 seq=%d(bob 离线)", seq1)

	ev := expectOffline(sub, uidBob, offlineConv, seq1)
	if ev == nil {
		return failed == 0
	}
	ok("收到离线触达事件 uid=%d seq=%d preview=%q", ev.GetUid(), ev.GetSeq(), ev.GetPreview())
	if ev.GetPreview() != "@bob 看下这条" {
		fail("preview = %q, want \"@bob 看下这条\"", ev.GetPreview())
	} else {
		ok("preview 是会话摘要,且不含控制字符")
	}
	if !ev.GetMention() {
		fail("@bob 的消息 mention 应为 true")
	} else {
		ok("mention=true(@ 强提醒)")
	}
	if ev.GetSender() != uidAlice || ev.GetTs() <= 0 || ev.GetCount() != 1 {
		fail("sender/ts/count = %d/%d/%d", ev.GetSender(), ev.GetTs(), ev.GetCount())
	} else {
		ok("sender/ts/count 正确")
	}

	// ---- 2. bob 上线:同样再发一条,不应该再有事件 ----
	bob := mustLogin(tkBob, "offline-bob")
	defer bob.Close()
	// 让 presence 注册完成(bob 的 AUTH_OK 已回,presence 在网关 OnAuthed 里写)。
	time.Sleep(200 * time.Millisecond)

	seq2 := alice.sendMsgRaw(offlineConv, "offline-2", contentText("现在 bob 在线了"))
	ok("alice 再发一条 seq=%d(bob 在线)", seq2)

	if extra := drainOffline(sub, offlineConv, 2*time.Second); extra != nil {
		fail("bob 在线却收到离线事件 seq=%d", extra.GetSeq())
	} else {
		ok("收件人在线时不发离线事件")
	}

	// ---- 3. 非消息不触达:alice 撤回上一条(revoke 记录不产生通知) ----
	// 先让 bob 离线,再撤回,确认没有事件。
	bob.Close()
	time.Sleep(200 * time.Millisecond)
	if _, okRevoke := alice.revoke(offlineConv, "offline-2", seq2); okRevoke {
		ok("alice 撤回 seq=%d", seq2)
	}
	if extra := drainOffline(sub, offlineConv, 2*time.Second); extra != nil {
		fail("撤回不该产生离线触达,却收到 seq=%d", extra.GetSeq())
	} else {
		ok("撤回记录不产生离线触达")
	}

	if failed > 0 {
		fail("S3 套件共 %d 条失败", failed)
		return false
	}
	return true
}

// contentText 构造一条纯文本 Content。
func contentText(text string) *msgv1.Content {
	return &msgv1.Content{
		Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: text}},
	}
}

// contentWithMention 构造带 @ 的文本 Content。
func contentWithMention(text string, uids ...int64) *msgv1.Content {
	return &msgv1.Content{
		Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: text, Mention: uids}},
	}
}

// expectOffline 等一条指定收件人/会话/seq 的离线事件。
func expectOffline(sub *nats.Subscription, uid int64, conv string, seq int64) *offlinev1.OfflineEvent {
	deadline := time.Now().Add(offlineWait)
	for time.Now().Before(deadline) {
		m, err := sub.NextMsg(time.Until(deadline))
		if err != nil {
			fail("等离线事件超时: %v", err)
			return nil
		}
		var ev offlinev1.OfflineEvent
		if err := proto.Unmarshal(m.Data, &ev); err != nil {
			fail("解离线事件: %v", err)
			continue
		}
		if ev.GetUid() == uid && ev.GetConv() == conv && ev.GetSeq() == seq {
			return &ev
		}
		// 别的会话/别人的事件:忽略(同一 NATS 上可能有并发用例)。
	}
	fail("没等到 uid=%d conv=%s seq=%d 的离线事件", uid, conv, seq)
	return nil
}

// drainOffline 在 quiet 窗口内找指定会话的离线事件;没有返回 nil。
func drainOffline(sub *nats.Subscription, conv string, quiet time.Duration) *offlinev1.OfflineEvent {
	deadline := time.Now().Add(quiet)
	for time.Now().Before(deadline) {
		m, err := sub.NextMsg(time.Until(deadline))
		if err != nil {
			return nil
		}
		var ev offlinev1.OfflineEvent
		if err := proto.Unmarshal(m.Data, &ev); err != nil {
			continue
		}
		if ev.GetConv() == conv {
			return &ev
		}
	}
	return nil
}
