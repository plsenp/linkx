// rebalance 套件验证消费组扩缩容 —— HANDOVER「没测的」清单第三条。
//
// store 与 pusher 都是 franz-go 消费组消费者。此前只有单实例在跑,
// 「扩容时分区重新分配、缩容/崩溃时 offset 接管、交接窗口的消息不丢」
// 这些属性从未被真实验证过。生产里 rebalance 是常态:滚动发布、实例崩溃、
// 扩缩容,每一件都会触发它。
//
// 两个语义前提(来自代码,套件把它们变成断言):
//
//   - 动态成员(没有静态 instance id):SIGTERM → Close → LeaveGroup,
//     rebalance 立即发生;kill -9 → 组长要等 session timeout(10s)才把死
//     成员踢出去。两条路径的时间预期不同,套件分开验。
//   - 处理完才提交(DisableAutoCommit + 处理后 Commit):交接窗口里没提交
//     的那批会被接手方重放。重复由主键(落库)与 (conv, seq)(推送)吃掉,
//     不允许丢。
//
// 拓扑:形态 B 五进程(ingress / sequencer / store / pusher / gateway)外部
// 启动。本套件托管 pusher2 与 store2 —— 扩容对象、崩溃对象必须握在手里。
// 进程日志在 logs/ 下。
//
// 必须先 ./reset.sh,且只在形态 B 拓扑下跑(见 README)。
package main

import (
	"context"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/plsenp/linkx/internal/caller"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

const (
	groupPusher  = "linkx-pusher"
	groupStore   = "linkx-store"
	convReb      = "g:reb"
	topicSeq     = "kafka-seq"
	sessionWait  = 10 * time.Second // 客户端配置的 session timeout
	numPartTotal = 64               // kafka-seq 的分区数
)

// ---- 进程的优雅关停:rebalance 的「缩容」路径必须走 SIGTERM ----

// term 发 SIGTERM 并等进程退出。
//
// 与 kill9 的区别不是礼貌,而是协议:Close() 会发 LeaveGroup,组长立刻
// rebalance;kill -9 什么也不发,组长要等 session timeout。用返回值断言
// 「优雅关停在时限内完成」—— 卡住比慢更严重,值得单独红。
func (p *proc) term(timeout time.Duration) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return true
	}
	p.done = true
	if p.cmd.Process == nil {
		return true
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan struct{})
	go func() {
		_, _ = p.cmd.Process.Wait()
		close(done)
	}()
	select {
	case <-done:
		_ = p.logf.Close()
		return true
	case <-time.After(timeout):
		_ = p.cmd.Process.Kill()
		_ = p.logf.Close()
		return false
	}
}

// ---- Kafka / PG 观测:rebalance 的结果只能从集群侧看 ----

func kafkaCLI(args ...string) string {
	full := append([]string{
		"exec", "linkx-e2e-kafka-1", "/opt/kafka/bin/kafka-consumer-groups.sh",
		"--bootstrap-server", "localhost:29092",
	}, args...)
	out, err := exec.Command("docker", full...).CombinedOutput()
	if err != nil {
		fail("kafka-consumer-groups %v: %v\n%s", args, err, string(out))
		return ""
	}
	return string(out)
}

// groupPartitions 解析 --describe:consumer-id → 该成员持有的分区集合。
//
// 用 describe 而不是 --state,是因为套件不但要知道「有几个成员」,还要知道
// 「victim 会话的分区归谁」—— 崩溃测试要 kill 的正是持有那个分区的实例,
// 否则「交接窗口的消息不丢」验的是运气好的那一半。
// consumer-id 为 "-" 的行是已提交 offset 但当前无人持有的分区,不算成员。
func groupPartitions(group string) map[string]map[int]bool {
	out := kafkaCLI("--describe", "--group", group)
	m := map[string]map[int]bool{}
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" || strings.HasPrefix(line, "GROUP") {
			continue
		}
		fs := strings.Fields(line)
		// GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID HOST CLIENT-ID
		if len(fs) < 7 || fs[1] != topicSeq {
			continue
		}
		if fs[6] == "-" {
			continue
		}
		p, err := strconv.Atoi(fs[2])
		if err != nil {
			fail("group describe:不可解析的分区 %q(%q)", fs[2], line)
			return nil
		}
		if m[fs[6]] == nil {
			m[fs[6]] = map[int]bool{}
		}
		m[fs[6]][p] = true
	}
	return m
}

// waitGroupMembers 轮询到成员数等于 want 为止,返回最终分配。
// kill -9 路径要跨过 10s 的 session timeout,给 30s 余量。
func waitGroupMembers(group string, want int, timeout time.Duration) map[string]map[int]bool {
	deadline := time.Now().Add(timeout)
	for {
		m := groupPartitions(group)
		if len(m) == want {
			return m
		}
		if time.Now().After(deadline) {
			fail("消费组 %s 成员数 %d,在 %v 内没有变成 %d", group, len(m), timeout, want)
			return m
		}
		time.Sleep(1500 * time.Millisecond)
	}
}

// assertSplit 断言分配健全:每个成员至少一个分区,总数等于 64。
func assertSplit(m map[string]map[int]bool, what string) {
	total := 0
	for cid, set := range m {
		if len(set) == 0 {
			fail("%s:成员 %s 名下 0 个分区(空成员是 bug)", what, cid)
			return
		}
		total += len(set)
	}
	if total != numPartTotal {
		fail("%s:成员合计持有 %d 个分区, want %d", what, total, numPartTotal)
		return
	}
	counts := make([]string, 0, len(m))
	for _, set := range m {
		counts = append(counts, strconv.Itoa(len(set)))
	}
	ok("%s:%d 个成员,分区分配完整(每成员 %s 个)", what, len(m), strings.Join(counts, "/"))
}

// seqOffsets 读取 kafka-seq 各分区的 log end offset。
func seqOffsets() map[int]int64 {
	out, err := exec.Command("docker", "exec", "linkx-e2e-kafka-1",
		"/opt/kafka/bin/kafka-get-offsets.sh",
		"--bootstrap-server", "localhost:29092", "--topic", topicSeq,
		"--time", "-1").CombinedOutput()
	if err != nil {
		fail("kafka-get-offsets: %v\n%s", err, string(out))
		return nil
	}
	m := map[int]int64{}
	for _, line := range strings.Split(string(out), "\n") {
		// 形如 kafka-seq:0:123
		fs := strings.Split(strings.TrimSpace(line), ":")
		if len(fs) != 3 || fs[0] != topicSeq {
			continue
		}
		p, err1 := strconv.Atoi(fs[1])
		off, err2 := strconv.ParseInt(fs[2], 10, 64)
		if err1 != nil || err2 != nil {
			continue
		}
		m[p] = off
	}
	return m
}

func pgQuery(q string) string {
	out, err := exec.Command("docker", "exec", "linkx-e2e-pg-1",
		"psql", "-U", "postgres", "-d", "linkx", "-Atc", q).CombinedOutput()
	if err != nil {
		fail("psql %q: %v (%s)", q, err, strings.TrimSpace(string(out)))
		return ""
	}
	return strings.TrimSpace(string(out))
}

// waitConvMsg 轮询等一条消息落库。落库与推送是两个消费者,而这里要断言的
// 恰恰是 store 在交接之后仍会补上 —— 所以轮询上限放宽到交接时间之上。
func waitConvMsg(conv string, seq int64, timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for {
		n := pgQuery(fmt.Sprintf(
			"select count(*) from conv_msg where conv_id='%s' and seq=%d", conv, seq))
		if n == "1" {
			ok("conv_msg 已落 %s seq=%d", conv, seq)
			return
		}
		if time.Now().After(deadline) {
			fail("conv_msg 迟迟没有 %s seq=%d(%v 内)", conv, seq, timeout)
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// awaitPush 等指定 seq 的推送到达,期间到达的同会话其他推送(早前的状态
// 事件、交接重放产生的重复)一律丢弃。返回 nil 表示超时(已 fail)。
func awaitPush(c *client, conv string, want int64, timeout time.Duration) *gatewayv1.Push {
	deadline := time.Now().Add(timeout)
	for {
		p := c.tryExpectPush(conv, 2*time.Second)
		if p == nil {
			if time.Now().After(deadline) {
				fail("uid %d 等 %s seq=%d 的推送超时(%v)", c.uid, conv, want, timeout)
				return nil
			}
			continue
		}
		if p.GetSeq() == want {
			return p
		}
		// 同会话但 seq 不对(状态事件、重放的重复),丢弃后继续等。
	}
}

// ---- 套件主体 ----

func runRebalance() bool {
	defer runCleanups()

	conn, err := grpc.NewClient(coreAddr, append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, caller.DialOptions(callerE2E, callerToken)...)...)
	if err != nil {
		fatal("dial core", err)
	}
	convCli := convv1.NewConvServiceClient(conn)
	cctx, ccancel := context.WithTimeout(context.Background(), 240*time.Second)
	defer ccancel()

	// ---- 1. 会话与基线:单实例消费一切正常 ----
	if _, err := convCli.CreateConv(cctx, &convv1.CreateConvRequest{ConvId: convReb, OwnerUid: uidAlice}); err != nil {
		fatal("create conv", err)
	}
	alice, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect alice", err)
	}
	defer alice.Close()
	bob, err := dial(gatewayAddr)
	if err != nil {
		fatal("connect bob", err)
	}
	defer bob.Close()
	alice.auth(tkAlice, "ios")
	bob.auth(tkBob, "android")

	if _, err := convCli.AddMember(cctx, &convv1.AddMemberRequest{
		ConvId: convReb, ActorUid: uidAlice, Uid: uidBob,
	}); err != nil {
		fatal("add member", err)
	}
	awaitPush(alice, convReb, 1, 5*time.Second) // 入群事件 seq=1
	awaitPush(bob, convReb, 1, 5*time.Second)

	m1 := alice.sendMsg(convReb, "m1", []byte("baseline"))
	if m1 != 2 {
		fail("基线消息 seq=%d, want 2(入群事件=1)", m1)
	}
	// recvA/recvB 记录两个客户端实际收到的 seq。awaitPush 会把匹配帧从
	// pending 里消费掉,hasPush 只能查到还没被消费的 —— 所以「收到过」
	// 必须在这里显式记账,最后统一核对。
	recvA, recvB := map[int64]bool{}, map[int64]bool{}
	awaitBoth := func(conv string, want int64, timeout time.Duration) {
		if p := awaitPush(alice, conv, want, timeout); p != nil {
			recvA[p.GetSeq()] = true
		}
		if p := awaitPush(bob, conv, want, timeout); p != nil {
			recvB[p.GetSeq()] = true
		}
	}
	awaitBoth(convReb, 2, 5*time.Second)
	waitConvMsg(convReb, 2, 8*time.Second)
	ok("基线:单实例消费,事件与消息都正常(seq=1,2)")

	// ---- 2. pusher 扩容 ----
	//
	// 记下扩容前的 consumer-id:成员存活期内 consumer-id 稳定,加入后
	// 「新出现的那个」就是 pusher2 —— 不靠猜,靠前后两次 describe 的差。
	before := groupPartitions(groupPusher)
	if len(before) != 1 {
		fail("扩容前 linkx-pusher 应只有 1 个成员,实际 %d", len(before))
		return false
	}
	var cid1 string
	for cid := range before {
		cid1 = cid
	}

	pusher2 := startProc("pusher2", "./bin/pusher", "-config", "pusher.json")
	// 分区正在易主(eager 协议下旧成员要先全部 revoke),此刻就发消息 ——
	// 无论它最终落在谁手里,都必须在时限内被消费并送达。
	m2 := alice.sendMsg(convReb, "m2", []byte("during-scale-up"))
	awaitBoth(convReb, m2, 12*time.Second)

	split := waitGroupMembers(groupPusher, 2, 30*time.Second)
	assertSplit(split, "pusher 扩容后")
	ok("扩容期间的消息不丢(seq=%d)", m2)

	var cid2 string
	for cid := range split {
		if cid != cid1 {
			cid2 = cid
		}
	}
	if cid2 == "" || len(split[cid2]) == 0 {
		fail("找不到 pusher2 对应的成员(扩容前 cid=%s,扩容后 %d 个成员)", cid1, len(split))
		return false
	}
	ok("pusher2 的 consumer-id 已锁定,名下 %d 个分区", len(split[cid2]))

	// ---- 3. pusher 崩溃交接(kill -9 路径) ----
	//
	// victim 会话要落在 pusher2 的分区里:先造候选会话,用 kafka-seq 的
	// log end offset 差值实测每个会话的分区(不重新实现 murmur2,不假设
	// franz-go 的分区器),选中落在 pusher2 分区里的那个。然后 kill -9
	// pusher2 并立刻发消息:它落在死成员的分区上,只能等接手方从已提交
	// offset 继续 —— 这就是「交接窗口的消息不丢」的确定性验证。
	victim := pickVictim(split[cid2], convCli, cctx, alice)
	if victim == "" {
		return false
	}

	// victim 会话里已有的两条(探针消息 seq=1 只到 alice,入群事件 seq=2 到
	// 双方)先送达并丢弃,再 kill —— 否则 awaitPush 会把它们误当成目标消息。
	time.Sleep(2 * time.Second)
	awaitPush(alice, victim, 1, 8*time.Second)
	awaitPush(alice, victim, 2, 8*time.Second)
	awaitPush(bob, victim, 2, 8*time.Second)

	pusher2.kill9()
	k1 := alice.sendMsg(victim, "k1", []byte("sent-during-dead-window"))
	awaitPush(alice, victim, k1, 25*time.Second)
	awaitPush(bob, victim, k1, 25*time.Second)
	ok("kill -9 后,死分区上的消息 %v 内送达(session %v + 交接余量)",
		25*time.Second, sessionWait)

	after := waitGroupMembers(groupPusher, 1, 30*time.Second)
	assertSplit(after, "pusher 崩溃后")
	waitConvMsg(victim, k1, 25*time.Second)
	gap := alice.history(&gatewayv1.HistoryRequest{
		Conv: victim, Seq: 0, Limit: 50,
		Direction: historyv1.Direction_DIRECTION_FORWARD,
	})
	checkContiguous("victim 会话补缺口", gap, k1)

	// ---- 4. store 扩容 ----
	store2 := startProc("store2", "./bin/store", "-config", "store.json")
	m3 := alice.sendMsg(convReb, "m3", []byte("store-scale-up"))
	awaitBoth(convReb, m3, 12*time.Second)

	ssplit := waitGroupMembers(groupStore, 2, 30*time.Second)
	assertSplit(ssplit, "store 扩容后")
	waitConvMsg(convReb, m3, 10*time.Second)
	ok("store 扩容期间的消息不丢(seq=%d)", m3)

	// ---- 5. store 缩容(SIGTERM 路径:LeaveGroup,应该很快) ----
	if !store2.term(10 * time.Second) {
		fail("store2 优雅关停 10s 内没退出")
	} else {
		ok("store2 SIGTERM 优雅退出(LeaveGroup)")
	}
	waitGroupMembers(groupStore, 1, 10*time.Second)
	ok("store 缩容后回到单成员")
	m4 := alice.sendMsg(convReb, "m4", []byte("store-scale-down"))
	awaitBoth(convReb, m4, 10*time.Second)
	waitConvMsg(convReb, m4, 10*time.Second)

	// ---- 6. 全量完整性 ----
	gap = alice.history(&gatewayv1.HistoryRequest{
		Conv: convReb, Seq: 0, Limit: 50,
		Direction: historyv1.Direction_DIRECTION_FORWARD,
	})
	checkContiguous("g:reb 全量 FORWARD", gap, m4)
	for _, seq := range []int64{2, m2, m3, m4} {
		if !recvA[seq] {
			fail("alice 没收到 g:reb seq=%d(丢失)", seq)
		}
		if !recvB[seq] {
			fail("bob 没收到 g:reb seq=%d(丢失)", seq)
		}
	}
	if failed == 0 {
		ok("每条消息都送到了两个客户端,无一丢失")
	}

	fmt.Println()
	if failed > 0 {
		fmt.Printf("✗ %d 项失败\n", failed)
		return false
	}
	fmt.Println("✓ rebalance 套件全部通过")
	return true
}

// pickVictim 在候选会话里找一个分区落在 pusherSet(pusher2 的分区集合)里的。
//
// 实测手段:候选会话建好后,alice 立刻发一条探针消息(CreateConv 本身不
// 产生事件 —— 这是 conv 的设计:没人需要被通知「群建好了」),用 kafka-seq
// 的 log end offset 前后差值看它落在哪个分区。概率上 6 个候选还找不到的
// 概率约 1.6%。
func pickVictim(pusherSet map[int]bool, convCli convv1.ConvServiceClient, cctx context.Context, alice *client) string {
	for i := 0; i < 6; i++ {
		name := fmt.Sprintf("g:reb-v%d", i)
		before := seqOffsets()
		if _, err := convCli.CreateConv(cctx, &convv1.CreateConvRequest{ConvId: name, OwnerUid: uidAlice}); err != nil {
			fatal("create candidate "+name, err)
		}
		// alice 是群主即成员,发一条探针消息。入群校验在这里必然通过;
		// 发送失败(如定序还没就绪)就重试到本候选超时为止。
		sent := false
		deadline := time.Now().Add(6 * time.Second)
		var p int64 = -1
		for time.Now().Before(deadline) {
			if !sent {
				if _, err := alice.sendMsgE(name, "probe", []byte("probe")); err == nil {
					sent = true
				} else {
					time.Sleep(500 * time.Millisecond)
					continue
				}
			}
			after := seqOffsets()
			for part, off := range after {
				if off > before[part] {
					p = int64(part)
				}
			}
			if p >= 0 {
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		if p < 0 {
			fail("候选 %s 的探针消息迟迟没出现在 kafka-seq", name)
			return ""
		}
		if pusherSet[int(p)] {
			if _, err := convCli.AddMember(cctx, &convv1.AddMemberRequest{
				ConvId: name, ActorUid: uidAlice, Uid: uidBob,
			}); err != nil {
				fatal("add member to "+name, err)
			}
			ok("victim 会话 %s 实测落在分区 %d,归 pusher2", name, p)
			return name
		}
	}
	fail("6 个候选会话没有一个落在 pusher2 的分区里(概率 ~1.6%%,重跑即可)")
	return ""
}
