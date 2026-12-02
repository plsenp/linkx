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
	"sort"
	"time"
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
