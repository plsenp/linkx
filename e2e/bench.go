package main

// PF-01 的最小端到端压测基线。
//
// 它不复用 e2e 的断言套件(那些是「对不对」),只测「多快」:
//
//	单聊 "p:1001:1002" —— 不经过群成员查询,排除 conv_member 的干扰;
//	串行发送 —— 一条 SendAck 回来再发下一条,得到的是**单连接串行**的
//	下限,不是系统上限。测上限需要多连接并发,那是后续工具的事;
//	send ack 延迟 = 发送 → 收到 SendAck(produce + 定序 + 回复);
//	push 延迟      = 发送 → 接收端收到 Push(pusher 消费 + 扇出)。
//
// 形态 A/B 的拓扑不同但这条路径相同:同一份基线数字可以用来对比部署形态,
// 前提是记录清楚中间件规格与进程数。

import (
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// runBench 跑 N 条消息的端到端基线。返回 false 表示压测本身失败。
func runBench(n int) bool {
	if n <= 0 {
		return false
	}
	a, err := dial(gatewayAddr)
	if err != nil {
		fmt.Printf("压测:dial alice: %v\n", err)
		return false
	}
	defer a.Close()
	a.auth(tkAlice, "ios")

	b, err := dial(gatewayAddr)
	if err != nil {
		fmt.Printf("压测:dial bob: %v\n", err)
		return false
	}
	defer b.Close()
	b.auth(tkBob, "ios")

	conv := "p:1001:1002"
	// cmid 必须每次运行都不同:服务端按 (conv, sender, cmid) 去重,重复的
	// cmid 会拿到原 seq 但不重新推送 —— 复跑时预热永远等不到 Push。
	runID := fmt.Sprintf("%d", time.Now().UnixNano())

	// 预热:第一条不计入统计,让连接状态与推送路由就绪。
	if seq := a.sendMsg(conv, "bench-warmup-"+runID, []byte("warmup")); seq <= 0 {
		fmt.Println("压测:预热发送失败")
		return false
	}
	if b.tryExpectPush(conv, 5*time.Second) == nil {
		fmt.Println("压测:预热推送未收到")
		return false
	}

	sendLat := make([]time.Duration, 0, n)
	pushLat := make([]time.Duration, 0, n)
	start := time.Now()
	for i := 0; i < n; i++ {
		cmid := fmt.Sprintf("bench-%s-%d", runID, i)
		t0 := time.Now()
		a.sendMsg(conv, cmid, []byte("bench"))
		sendLat = append(sendLat, time.Since(t0))
		if b.tryExpectPush(conv, 10*time.Second) == nil {
			fmt.Printf("压测:第 %d 条的推送未收到\n", i)
			return false
		}
		pushLat = append(pushLat, time.Since(t0))
	}
	total := time.Since(start)

	fmt.Printf("\n== 压测基线(单连接串行,单聊 %s)==\n", conv)
	fmt.Printf("消息数 %d,总耗时 %s,吞吐 %.1f msg/s\n",
		n, total.Round(time.Millisecond), float64(n)/total.Seconds())
	reportLat("send ack", sendLat)
	reportLat("push", pushLat)
	return true
}

// reportLat 输出一组延迟的 avg/p50/p90/p99/max。
func reportLat(name string, ds []time.Duration) {
	if len(ds) == 0 {
		return
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	pct := func(p float64) time.Duration {
		i := int(float64(len(sorted)-1) * p)
		return sorted[i]
	}
	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	fmt.Printf("%-9s avg=%s p50=%s p90=%s p99=%s max=%s\n",
		name,
		(sum / time.Duration(len(sorted))).Round(time.Microsecond),
		pct(0.50).Round(time.Microsecond),
		pct(0.90).Round(time.Microsecond),
		pct(0.99).Round(time.Microsecond),
		sorted[len(sorted)-1].Round(time.Microsecond))
}

// runBenchConcurrent 是多连接并发压测:每对会话两个连接(发送端 + 接收端),
// conns 对并发;每个发送端用**流水线**方式连续发送(不等 ack),ack 与 push
// 都在接收侧匹配发送时刻并计算延迟。
//
// 与 runBench(单连接串行)的分工:
//   - runBench 测的是「单用户往返下限」——一条等 ack 再发下一条;
//   - 这里测「多连接并发的系统吞吐」——流水线 + 多会话(多 Kafka 分区),
//     才能看到 Kafka/sequencer/PG 的饱和点。
//
// 会话对来自 authmock.json 预置的 tok-b<i>a / tok-b<i>b(uid 2001..2064)。
// benchDebug 打开压测工具的调试输出(排查工具自身问题时用)。
var benchDebug = os.Getenv("BENCH_DEBUG") == "1"

func runBenchConcurrent(conns, perConn, maxInflight int) bool {
	if conns <= 0 || perConn <= 0 {
		return false
	}
	if conns > 64 {
		fmt.Println("压测:最多 64 对会话(authmock.json 预置的 token 上限)")
		return false
	}
	runID := fmt.Sprintf("%d", time.Now().UnixNano())

	type pairState struct {
		conv string
		send *client
		recv *client

		mu       sync.Mutex
		inflight map[uint32]time.Time // 连接 seq → 发送开始时间
		msgSent  map[int64]time.Time  // 消息 seq → 发送开始时间
		// pendingPush 是「push 先于 ack 到达」的暂存:流水线下两者在不同连接
		// 上并发,ack 还没被处理时 push 可能先到。等 ack 建立 msgSeq→t0 映射
		// 后再补算延迟(否则这些 push 会被当成未知而漏计)。
		pendingPush map[int64]time.Time // 消息 seq → push 到达时间
		ackCount    int
		pushCount   int
		ackLat      []time.Duration
		pushLat     []time.Duration
		// inflightCh 是在途窗口(容量 = maxInflight):发送端每发一条占一个坑,
		// 接收端每处理一个 ack 释放一个 —— 模拟真实客户端的「未确认条数上限」。
		inflightCh chan struct{}
	}

	pairs := make([]*pairState, 0, conns)
	for i := 0; i < conns; i++ {
		uidA := int64(2000 + i*2 + 1)
		uidB := uidA + 1
		s, err := dial(gatewayAddr)
		if err != nil {
			fmt.Printf("压测:dial pair %d sender: %v\n", i, err)
			return false
		}
		s.auth(fmt.Sprintf("tok-b%da", i+1), "ios")
		r, err := dial(gatewayAddr)
		if err != nil {
			fmt.Printf("压测:dial pair %d receiver: %v\n", i, err)
			return false
		}
		r.auth(fmt.Sprintf("tok-b%db", i+1), "ios")
		pairs = append(pairs, &pairState{
			conv:        fmt.Sprintf("p:%d:%d", uidA, uidB),
			send:        s,
			recv:        r,
			inflight:    make(map[uint32]time.Time, perConn),
			msgSent:     make(map[int64]time.Time, perConn),
			pendingPush: make(map[int64]time.Time, perConn),
			inflightCh:  make(chan struct{}, maxInflight),
		})
	}
	defer func() {
		for _, p := range pairs {
			p.send.Close()
			p.recv.Close()
		}
	}()

	// 接收端:发送端连接收 ack,接收端连接收 push。
	for _, p := range pairs {
		p := p
		go func() { // ack 侧
			for {
				select {
				case f := <-p.send.in:
					switch f.Cmd {
					case cmdSendAck:
						var ack gatewayv1.SendAck
						ok := proto.Unmarshal(f.Payload, &ack) == nil
						p.mu.Lock()
						t0, matched := p.inflight[f.Seq]
						if matched && ok {
							p.ackCount++
							p.ackLat = append(p.ackLat, time.Since(t0))
							p.msgSent[ack.Seq] = t0
							// push 可能比 ack 先到:当时没有 msgSeq→t0 映射,
							// 先暂存,现在补算(不补的话这批 push 会被漏计,
							// 表现为「超时」)。
							if recvAt, pok := p.pendingPush[ack.Seq]; pok {
								delete(p.pendingPush, ack.Seq)
								p.pushCount++
								p.pushLat = append(p.pushLat, recvAt.Sub(t0))
							}
						}
						p.mu.Unlock()
						// 无论是否匹配上都要释放窗口:ack 可能比发送端的
						// inflight 记录先到(快速响应),此时算不出延迟,但
						// 不释放会让发送端永久卡在窗口上 —— 压测工具死锁。
						if maxInflight > 0 {
							<-p.inflightCh
						}
					case cmdError:
						p.mu.Lock()
						p.ackCount++
						p.ackLat = append(p.ackLat, 0) // 失败样本不影响分位数主力
						p.mu.Unlock()
						if maxInflight > 0 {
							<-p.inflightCh
						}
					}
				case <-p.send.dead:
					return
				}
			}
		}()
		go func() { // push 侧
			for {
				select {
				case f := <-p.recv.in:
					if f.Cmd != cmdPush {
						continue
					}
					var push gatewayv1.Push
					if proto.Unmarshal(f.Payload, &push) != nil || push.GetConv() != p.conv {
						continue
					}
					p.mu.Lock()
					if t0, ok := p.msgSent[push.GetSeq()]; ok {
						p.pushCount++
						p.pushLat = append(p.pushLat, time.Since(t0))
					} else {
						// ack 还没处理到:暂存,pushCount 由 ack 侧补算。
						p.pendingPush[push.GetSeq()] = time.Now()
					}
					p.mu.Unlock()
				case <-p.recv.dead:
					return
				}
			}
		}()
	}

	// 同时开闸:所有发送端一起开始,才是并发。
	gate := make(chan struct{})
	var sendWG sync.WaitGroup
	for _, p := range pairs {
		p := p
		sendWG.Add(1)
		go func() {
			defer sendWG.Done()
			<-gate
			for i := 0; i < perConn; i++ {
				if benchDebug {
					fmt.Printf("[debug] %s send %d\n", p.conv, i)
				}
				if maxInflight > 0 {
					p.inflightCh <- struct{}{} // 在途已满:等 ack 释放
				}
				cmid := fmt.Sprintf("bench-%s-%d-%d", runID, i, len(p.conv))
				t0 := time.Now()
				seq := p.send.send(cmdSend, mustMarshal(&gatewayv1.SendRequest{
					Conv: p.conv, Cmid: cmid, Body: textBody([]byte("bench")),
				}))

				p.mu.Lock()
				p.inflight[seq] = t0
				p.mu.Unlock()
			}
		}()
	}

	start := time.Now()
	close(gate)
	sendWG.Wait()
	if benchDebug {
		fmt.Printf("[debug] 发送阶段完成: %s\n", time.Since(start).Round(time.Millisecond))
		for i, p := range pairs {
			p.mu.Lock()
			fmt.Printf("[debug] pair %d: ack=%d push=%d inflight=%d\n", i, p.ackCount, p.pushCount, len(p.msgSent))
			p.mu.Unlock()
		}
	}

	// 等所有 push 到达(超时按失败处理):发送完成不等于链路完成。
	deadline := time.Now().Add(60 * time.Second)
	for {
		done := true
		totalPush := 0
		for _, p := range pairs {
			p.mu.Lock()
			if p.pushCount < perConn {
				done = false
			}
			totalPush += p.pushCount
			p.mu.Unlock()
		}
		if done {
			break
		}
		if time.Now().After(deadline) {
			fmt.Printf("\n压测:超时,收到 push %d/%d\n", totalPush, conns*perConn)
			return false
		}
		time.Sleep(5 * time.Millisecond)
	}
	total := time.Since(start)

	var (
		ackLat, pushLat []time.Duration
		ackN, pushN     int
	)
	for _, p := range pairs {
		p.mu.Lock()
		ackLat = append(ackLat, p.ackLat...)
		pushLat = append(pushLat, p.pushLat...)
		ackN += p.ackCount
		pushN += p.pushCount
		p.mu.Unlock()
	}

	fmt.Printf("\n== 并发压测(会话对 %d,每连接 %d 条,流水线)==\n", conns, perConn)
	fmt.Printf("消息数 %d,总耗时 %s,吞吐 %.1f msg/s(ack=%d push=%d)\n",
		conns*perConn, total.Round(time.Millisecond),
		float64(conns*perConn)/total.Seconds(), ackN, pushN)
	reportLat("send ack", ackLat)
	reportLat("push", pushLat)
	return true
}
