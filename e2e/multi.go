// multi 套件验证两件事,都是 HANDOVER「没测的」清单上前两名:
//
//  1. 多网关路由 —— pusher 按网关分组、逐网关投递这一段,从未被两台真实
//     网关验证过。单网关下「推给谁」退化为「推给自己」,分组逻辑形同虚设。
//  2. 崩溃场景 —— 网关被 kill -9 后的推送丢失窗口、presence TTL 兜底、
//     客户端迁移网关后从历史补缺口;sequencer 被 kill -9 后的去重与 seq
//     连续性(单测里是 fake,这里是真 Kafka + 真 PG)。
//
// 拓扑是形态 B:ingress / store / pusher / gateway 外部启动,sequencer 与
// gateway2 由本套件自己管理 —— 要 kill -9 它们就得握着进程句柄。进程日志
// 在 logs/ 下。
//
// 必须先跑 ./reset.sh,且只在形态 B 拓扑下跑(见 README 的「多网关 + 崩溃」)。
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

const (
	addrGW1     = "127.0.0.1:8080" // gateway,外部启动
	addrGW2     = "127.0.0.1:8081" // gateway2,套件管理,是被 kill 的对象
	pushAddrGW1 = "127.0.0.1:9091"
	pushAddrGW2 = "127.0.0.1:9092"
	convMulti   = "g:multi"
	ttlWait     = 12 * time.Second // presence_ttl=10s + 轮询余量
)

// ---- 进程管理:被 kill 的对象必须握在手里 ----

type proc struct {
	name string
	cmd  *exec.Cmd
	logf *os.File

	mu   sync.Mutex
	done bool
}

var managed []*proc

func startProc(name string, args ...string) *proc {
	if err := os.MkdirAll("logs", 0o755); err != nil {
		fatal("mkdir logs", err)
	}
	lf, err := os.OpenFile(filepath.Join("logs", name+".log"),
		os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		fatal("open log for "+name, err)
	}
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdout, cmd.Stderr = lf, lf
	if err := cmd.Start(); err != nil {
		fatal("start "+name, err)
	}
	p := &proc{name: name, cmd: cmd, logf: lf}
	managed = append(managed, p)
	return p
}

// kill9 是幂等的:SIGKILL + 收尸。套件结束(无论成败)都会对托管进程调它,
// 否则一次失败退出会留下一组孤儿进程。
func (p *proc) kill9() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return
	}
	p.done = true
	if p.cmd.Process != nil {
		_ = p.cmd.Process.Kill() // SIGKILL,与 kill -9 等价
		_, _ = p.cmd.Process.Wait()
	}
	_ = p.logf.Close()
}

func waitTCP(addr string, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	var last error
	for {
		c, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		last = err
		if time.Now().After(deadline) {
			fatal("wait "+addr, last)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// ---- Redis 观测:在线状态的行为只能从 Redis 侧看 ----

func redisCli(args ...string) []string {
	full := append([]string{"exec", "linkx-e2e-redis-1", "redis-cli", "--raw"}, args...)
	out, err := exec.Command("docker", full...).CombinedOutput()
	if err != nil {
		fail("redis-cli %v: %v (%s)", args, err, strings.TrimSpace(string(out)))
		return nil
	}
	s := strings.TrimSpace(string(out))
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

// runCleanups 收掉套件托管的所有进程。fatal 与正常退出共用:
// 一次失败的运行不能留下一组占着端口和消费组的孤儿进程。
func runCleanups() {
	for _, p := range managed {
		p.kill9()
	}
}

func runMulti() bool {
	defer func() {
		for _, p := range managed {
			p.kill9()
		}
	}()

	// ---- 0. 托管进程:sequencer 与 gateway2 ----
	seqP := startProc("sequencer", "./bin/sequencer", "-config", "sequencer.json")
	gw2 := startProc("gateway2", "./bin/gateway", "-config", "gateway2.json")
	waitTCP(addrGW2, 15*time.Second)
	time.Sleep(2 * time.Second) // 给 sequencer 一点 claim 分区的时间

	// ---- 1. 建群 + 双网关接入 ----
	conn, err := grpc.NewClient(coreAddr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(callerE2E, callerToken)...)...)
	if err != nil {
		fatal("dial core", err)
	}
	conv := convv1.NewConvServiceClient(conn)

	cctx, ccancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer ccancel()
	if _, err := conv.CreateConv(cctx, &convv1.CreateConvRequest{ConvId: convMulti, OwnerUid: uidAlice}); err != nil {
		fatal("create conv", err)
	}

	alice1, err := dial(addrGW1) // alice 的手机,连 gw1
	if err != nil {
		fatal("connect alice@gw1", err)
	}
	defer alice1.Close()
	bob, err := dial(addrGW2) // bob 只连 gw2
	if err != nil {
		fatal("connect bob@gw2", err)
	}
	defer bob.Close()
	alice1.auth(tkAlice, "ios")
	bob.auth(tkBob, "android")

	if _, err := conv.AddMember(cctx, &convv1.AddMemberRequest{
		ConvId: convMulti, ActorUid: uidAlice, Uid: uidBob,
	}); err != nil {
		fatal("add member", err)
	}

	// 入群事件必须横跨网关送到 bob(gw2)—— 这是「pusher 按网关分组」
	// 第一次被真实验证:gw1 上没有 bob 的任何连接。
	ev := bob.expectPush(convMulti, 8*time.Second)
	checkEvent(ev, "bob@gw2")
	alice1.expectPush(convMulti, 3*time.Second) // alice 的 actor 副本
	ok("跨网关事件:bob 只连着 gw2,入群事件经 pusher → gw2 送达")

	// ---- 2. 跨网关消息 ----
	seq1 := alice1.sendMsg(convMulti, "m1", []byte("msg-1"))
	if p := alice1.expectPush(convMulti, 3*time.Second); p.GetSeq() != seq1 {
		fail("alice@gw1 收到 seq=%d, want %d", p.GetSeq(), seq1)
	}
	if p := bob.expectPush(convMulti, 3*time.Second); p.GetSeq() != seq1 {
		fail("bob@gw2 收到 seq=%d, want %d", p.GetSeq(), seq1)
	}
	ok("跨网关消息:gw1 与 gw2 各自投递到本地连接(seq=%d)", seq1)

	// ---- 3. 同一 uid 的两条连接分布在两台网关 ----
	//
	// 顶号键是「同 uid 同 device」,device 不同就不互踢 —— 这是多端语义。
	alice2, err := dial(addrGW2) // alice 的平板,连 gw2
	if err != nil {
		fatal("connect alice@gw2", err)
	}
	defer alice2.Close()
	alice2.auth(tkAlice, "ios-2")

	seq2 := alice1.sendMsg(convMulti, "m2", []byte("msg-2"))
	for _, c := range []*client{alice1, alice2, bob} {
		if p := c.expectPush(convMulti, 3*time.Second); p.GetSeq() != seq2 {
			fail("uid %d 收到 seq=%d, want %d", c.uid, p.GetSeq(), seq2)
		}
	}
	ok("同一 uid 两台网关各一条连接,三条连接都收到(seq=%d)", seq2)
	expectNoDup(alice1, convMulti, seq2)
	expectNoDup(alice2, convMulti, seq2)
	expectNoDup(bob, convMulti, seq2)

	// ---- 4. Redis 侧核对在线记录 ----
	joinHas(redisCli("HVALS", "online:1001"), "alice 在线记录应同时含两台网关",
		pushAddrGW1, pushAddrGW2)
	onlyHas(redisCli("HVALS", "online:1002"), "bob 在线记录", pushAddrGW2)

	// ---- 5. kill -9 gw2:连接断开,其他网关照常 ----
	gw2.kill9()
	if !alice2.expectDead(3 * time.Second) {
		fail("gw2 被 kill -9 后 alice 的 gw2 连接还活着")
	} else if !bob.expectDead(3 * time.Second) {
		fail("gw2 被 kill -9 后 bob 的连接还活着")
	} else {
		ok("gw2 被 kill -9,它上面的连接立刻断开")
	}

	seq3 := alice1.sendMsg(convMulti, "m3", []byte("msg-3"))
	if p := alice1.expectPush(convMulti, 3*time.Second); p.GetSeq() != seq3 {
		fail("崩溃期间 alice@gw1 收到 seq=%d, want %d", p.GetSeq(), seq3)
	} else {
		ok("网关崩溃不影响其他网关的投递(alice@gw1 收到 seq=%d)", seq3)
	}
	// 死网关上的用户此刻收不到,但消息必须已落库 —— 这是补缺口的前提。
	if got := len(alice1.historyUntil(convMulti, int(seq3), 5*time.Second).GetMsgs()); got < int(seq3) {
		fail("崩溃期间的消息没落库:只有 %d 条, want ≥ %d", got, seq3)
	} else {
		ok("崩溃期间的消息照常落库(seq ≤ %d),补缺口有据可依", seq3)
	}

	// ---- 6. TTL 兜底(把之前的手工观察变成断言) ----
	onlyHas(redisCli("HVALS", "online:1002"), "刚崩溃时 bob 的在线记录(TTL 未过期)", pushAddrGW2)
	time.Sleep(ttlWait)
	if v := redisCli("EXISTS", "online:1002"); len(v) != 1 || v[0] != "0" {
		fail("TTL 过后 online:1002 仍存在:%v(网关 kill -9 后记录必须被 TTL 清掉)", v)
	} else {
		ok("TTL 兜底:死网关的在线记录 %v 后自动消失", ttlWait)
	}
	onlyHas(redisCli("HVALS", "online:1001"), "alice 在线记录(dev2 字段已被 TTL 清掉)", pushAddrGW1)

	// ---- 7. bob 迁移到 gw1,FORWARD 补缺口 ----
	bob2, err := dial(addrGW1)
	if err != nil {
		fatal("connect bob@gw1", err)
	}
	bob2.auth(tkBob, "android")
	gap := bob2.history(&gatewayv1.HistoryRequest{
		Conv: convMulti, Seq: 0, Limit: 50,
		Direction: historyv1.Direction_DIRECTION_FORWARD,
	})
	checkContiguous("bob 迁移网关后补缺口", gap, seq3)
	bob2.Close()

	// ---- 8. 重启 gw2,推送恢复 ----
	gw2 = startProc("gateway2", "./bin/gateway", "-config", "gateway2.json")
	waitTCP(addrGW2, 15*time.Second)
	bob3, err := dial(addrGW2)
	if err != nil {
		fatal("reconnect bob@gw2", err)
	}
	defer bob3.Close()
	bob3.auth(tkBob, "android")

	// pushclient 对 9092 的池化连接可能还在重连退避(fail-fast 语义下第一条
	// RPC 可能直接失败),失败只计数不重试 —— 所以多给一次机会。这本身也是
	// 对「网关推送失败只计数」语义的演练。
	seq4 := alice1.sendMsg(convMulti, "m4", []byte("msg-4"))
	p := bob3.tryExpectPush(convMulti, 3*time.Second)
	if p == nil {
		ok("第一条推送未达(pushclient 重连退避中),再发一条")
		seq4 = alice1.sendMsg(convMulti, "m4b", []byte("msg-4b"))
		p = bob3.tryExpectPush(convMulti, 3*time.Second)
	}
	if p == nil {
		fail("gw2 重启后推送一直没恢复")
	} else if p.GetSeq() != seq4 {
		fail("gw2 重启后 bob 收到 seq=%d, want %d", p.GetSeq(), seq4)
	} else {
		ok("gw2 重启并重新注册,推送恢复(seq=%d)", p.GetSeq())
	}

	// ---- 9. sequencer 崩溃与恢复 ----
	//
	// 静默期 kill(没有在途消息),恢复后验两条:重发同 cmid 拿回原 seq
	// (去重表从 PG 段恢复),新消息 seq 继续(检查点恢复)。
	seqA := alice1.sendMsg(convMulti, "crash-1", []byte("crash-1"))
	seqP.kill9()
	seqP = startProc("sequencer", "./bin/sequencer", "-config", "sequencer.json")

	// 重启期间的发送没有 ack;重发同 cmid,sequencer 起来后去重表把它判成
	// 旧消息,回原 seq。轮询到恢复为止。
	var seqGot int64
	deadline := time.Now().Add(30 * time.Second)
	for seqGot == 0 {
		s, err := alice1.sendMsgE(convMulti, "crash-1", []byte("crash-1"))
		if err == nil {
			seqGot = s
			break
		}
		if time.Now().After(deadline) {
			fail("sequencer 重启后 30s 内没有恢复:%v", err)
			break
		}
		time.Sleep(time.Second)
	}
	if seqGot != 0 {
		if seqGot != seqA {
			fail("崩溃后重发同 cmid 拿到 seq=%d, want %d(去重必须跨进程存活)", seqGot, seqA)
		} else {
			ok("sequencer kill -9 后重启,重发同 cmid 拿回原 seq=%d", seqGot)
		}
	}

	seqB, err := alice1.sendMsgE(convMulti, "crash-2", []byte("crash-2"))
	if err != nil {
		fail("恢复后发送新消息:%v", err)
	} else if seqB != seqGot+1 {
		fail("恢复后新消息 seq=%d, want %d(检查点必须连续)", seqB, seqGot+1)
	} else {
		ok("检查点恢复:新消息 seq=%d 紧接其后,无空洞", seqB)
	}

	// 全量连续性:FORWARD 从 0 拉到头,seq 必须是 1..seqB 无缺无重。
	gap = bob3.history(&gatewayv1.HistoryRequest{
		Conv: convMulti, Seq: 0, Limit: 50,
		Direction: historyv1.Direction_DIRECTION_FORWARD,
	})
	checkContiguous("全量 FORWARD", gap, seqB)

	fmt.Println()
	if failed > 0 {
		fmt.Printf("✗ %d 项失败\n", failed)
		return false
	}
	fmt.Println("✓ 多网关 + 崩溃场景全部通过")
	return true
}

// ---- 断言辅助 ----

func checkEvent(p *gatewayv1.Push, who string) {
	if p.GetKind() != "conv_event" {
		fail("%s 收到 kind=%q, want conv_event", who, p.GetKind())
		return
	}
	var ce convv1.ConvEvent
	if err := proto.Unmarshal(p.GetBody(), &ce); err != nil {
		fail("解 ConvEvent: %v", err)
		return
	}
	if ce.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_JOINED || ce.GetTargetUid() != uidBob {
		fail("入群事件 = %v/%d, want MEMBER_JOINED/%d", ce.GetType(), ce.GetTargetUid(), uidBob)
		return
	}
}

// expectNoDup 在窗口内确认没有重复推送。pusher 按网关分组,同一条消息对
// 一条连接只该投一次 —— 分组写错(重复入组)时这里会红。
func expectNoDup(c *client, conv string, seq int64) {
	deadline := time.Now().Add(400 * time.Millisecond)
	for {
		if c.hasPush(conv, seq) {
			fail("uid %d 收到重复推送 seq=%d", c.uid, seq)
			return
		}
		remain := time.Until(deadline)
		if remain <= 0 {
			return
		}
		select {
		case f := <-c.in:
			c.stash(f)
		case <-time.After(remain):
			return
		}
	}
}

// checkContiguous 断言一页 FORWARD 从 seq=1 连续到 want,无缺无重。
func checkContiguous(what string, r *gatewayv1.HistoryResult, want int64) {
	msgs := r.GetMsgs()
	if len(msgs) == 0 {
		fail("%s:没拉到任何消息", what)
		return
	}
	prev := int64(0)
	for i, m := range msgs {
		if m.GetSeq() != prev+1 {
			fail("%s:第 %d 条 seq=%d, want %d(必须从 1 连续)", what, i, m.GetSeq(), prev+1)
			return
		}
		prev = m.GetSeq()
	}
	if prev != want {
		fail("%s:拉到 seq=%d, want %d", what, prev, want)
		return
	}
	ok("%s:%d 条 seq=1..%d 连续无缺无重", what, len(msgs), want)
}

// joinHas 断言在线记录里包含给定的每一个网关地址。
func joinHas(vals []string, what string, want ...string) {
	set := map[string]bool{}
	for _, v := range vals {
		set[strings.TrimSpace(v)] = true
	}
	for _, w := range want {
		if !set[w] {
			fail("%s:%v 缺 %s", what, vals, w)
			return
		}
	}
	ok("%s:%v", what, vals)
}

// onlyHas 断言在线记录恰好只有给定地址(既不缺也不多)。
func onlyHas(vals []string, what string, want string) {
	if len(vals) != 1 || strings.TrimSpace(vals[0]) != want {
		fail("%s = %v, want [%s]", what, vals, want)
		return
	}
	ok("%s:%v", what, vals)
}
