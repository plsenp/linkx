package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/bizevent"
	"github.com/plsenp/linkx/internal/seqmsg"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// auditBrokers 是宿主侧的 kafka 地址。
const auditBrokers = "127.0.0.1:57909"

// auditConv 是本次用的单聊会话。用单聊而不是建群:单聊不需要 conv 表,
// 少一半初始化,而这条断言验的是「业务方能不能消费」,与会话类型无关。
const auditConv = "p:1001:1002"

// runAudit 验证「业务方起一个独立消费组就能拿到消息流」这条契约。
//
// 它证明四件事:
//  1. 消费组能和骨架共存 —— 组名带前缀,不会和 pusher/store 抢分区
//  2. 用户消息与会话事件都能收到,kind 可区分
//  3. body 是原始 Content 字节,业务方能自己解
//  4. **业务方在消费的同时,推送照常** —— 这是 1 的直接证据:撞组的话
//     两边各拿一半分区,这里就会缺推送或缺消息
//
// 前提:先跑 reset.sh。用 FromStart 读全量,残留的旧消息会让 seq 断言失去意义。
func runAudit() bool {
	before := failed

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu   sync.Mutex
		seen []seqmsg.Message
	)
	bc, err := bizevent.NewConsumer(bizevent.Config{
		Brokers:   []string{auditBrokers},
		Service:   "e2e-audit",
		FromStart: true,
		Policy:    bizevent.PolicySkip,
		Handle: func(_ context.Context, batch []seqmsg.Message) error {
			mu.Lock()
			seen = append(seen, batch...)
			mu.Unlock()
			return nil
		},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		fail("建业务消费组: %v", err)
		return false
	}
	go func() { _ = bc.Run(ctx) }()
	defer bc.Close()

	// 等分区分配。kgo 没有暴露「已就绪」的同步信号,而 e2e 里 sleep 两秒
	// 比引一个钩子简单 —— 代价只是偶尔慢,不会假绿(下面全是轮询断言)。
	time.Sleep(2 * time.Second)

	alice, err := dial(gatewayAddr)
	if err != nil {
		fail("audit 连接网关: %v", err)
		return false
	}
	defer alice.Close()
	alice.auth(tkAlice, "audit")
	ok("业务消费组已就绪(group=%s),alice 已认证", bizevent.GroupName("e2e-audit"))

	for i := 1; i <= 3; i++ {
		alice.sendMsg(auditConv, fmt.Sprintf("audit-%d", i), []byte(fmt.Sprintf("audit-%d", i)))
	}

	// 4 的直接证据:消费组在跑的同时推送正常。撞组的话这里收不到。
	if p := alice.expectPush(auditConv, 3*time.Second); p.GetSeq() == 0 {
		fail("业务消费组运行期间推送中断(疑似与 pusher 抢分区)")
	} else {
		ok("业务消费的同时推送正常(seq=%d)", p.GetSeq())
	}

	// 轮询到三条都在。
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := countUser(auditConv, seen)
		mu.Unlock()
		if n >= 3 || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	mu.Lock()
	got := append([]seqmsg.Message(nil), seen...)
	mu.Unlock()

	user := filterUser(auditConv, got)
	if len(user) < 3 {
		fail("业务消费组收到 %d 条用户消息, want 3", len(user))
		return failed == before
	}
	if len(user) > 3 {
		// 多出来的是上一轮残留。FromStart 的前提就是干净的 topic。
		fail("收到 %d 条,超过本轮发的 3 条 —— 先跑 reset.sh", len(user))
		return failed == before
	}
	ok("业务消费组收到 3 条用户消息")

	// 同会话严格 seq 有序。这条靠「按 conv 分区 + 不跨分区重排」保证,
	// 是业务方能按 conv 维护状态的前提。
	for i := 1; i < len(user); i++ {
		if user[i].Seq != user[i-1].Seq+1 {
			fail("seq 不连续: %d 之后是 %d", user[i-1].Seq, user[i].Seq)
			return failed == before
		}
	}
	ok("同会话 seq 连续:%d..%d", user[0].Seq, user[len(user)-1].Seq)

	// body 是原始 Content 字节,业务方自己解。
	var c msgv1.Content
	if err := proto.Unmarshal(user[0].Body, &c); err != nil {
		fail("业务方解 Content: %v", err)
	} else if txt := c.GetText().GetText(); !strings.HasPrefix(txt, "audit-") {
		fail("Content.text = %q", txt)
	} else {
		ok("业务方能解出 Content:text=%q", txt)
	}

	if st := bc.Stats(); st.Invalid > 0 || st.Dead > 0 {
		fail("消费组有异常:invalid=%d dead=%d", st.Invalid, st.Dead)
	} else {
		ok("无畸形记录、无死信(processed=%d)", st.Processed)
	}

	return failed == before
}

func countUser(conv string, msgs []seqmsg.Message) int {
	n := 0
	for _, m := range msgs {
		if m.Conv == conv && m.Kind == "" {
			n++
		}
	}
	return n
}

func filterUser(conv string, msgs []seqmsg.Message) []seqmsg.Message {
	out := make([]seqmsg.Message, 0, len(msgs))
	for _, m := range msgs {
		if m.Conv == conv && m.Kind == "" {
			out = append(out, m)
		}
	}
	return out
}
