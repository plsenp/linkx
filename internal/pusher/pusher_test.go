package pusher

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/seqmsg"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// ---------- fakes ----------

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type fakeMembers struct {
	mu    sync.Mutex
	byID  map[string][]int64
	err   error
	calls []string
}

func (f *fakeMembers) ActiveMembers(_ context.Context, conv string) ([]int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, conv)
	if f.err != nil {
		return nil, f.err
	}
	return f.byID[conv], nil
}

func (f *fakeMembers) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

type fakePresence struct {
	mu      sync.Mutex
	byUID   map[int64][]string
	err     error
	batches [][]int64

	// 并发观测:running 是当前在飞的调用数,peak 是历史最大值。
	// 用来证明 routes 真的并发发起查询,而不是排队执行。
	running atomic.Int32
	peak    atomic.Int32
	// delay 让每次调用占住一会儿,给并发留出重叠窗口。
	delay time.Duration
}

func (f *fakePresence) Lookups(_ context.Context, uids []int64) (map[int64][]string, error) {
	if f.delay > 0 {
		n := f.running.Add(1)
		for {
			p := f.peak.Load()
			if n <= p || f.peak.CompareAndSwap(p, n) {
				break
			}
		}
		defer f.running.Add(-1)
		time.Sleep(f.delay)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.batches = append(f.batches, append([]int64(nil), uids...))
	if f.err != nil {
		return nil, f.err
	}
	out := make(map[int64][]string, len(uids))
	for _, uid := range uids {
		if gws, ok := f.byUID[uid]; ok {
			out[uid] = gws
		}
	}
	return out, nil
}

func (f *fakePresence) batchSizes() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int, len(f.batches))
	for i, b := range f.batches {
		out[i] = len(b)
	}
	return out
}

// allUIDs 返回查过的全部 uid,带重复 —— 重复本身就是要检查的东西之一。
func (f *fakePresence) allUIDs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []int64
	for _, b := range f.batches {
		out = append(out, b...)
	}
	return out
}

type pushCall struct {
	gateway string
	msg     seqmsg.Message
	uids    []int64
}

type fakeClient struct {
	mu     sync.Mutex
	calls  []pushCall
	errs   map[string]error
	result Result
}

func (f *fakeClient) Push(_ context.Context, gateway string, m seqmsg.Message, uids []int64) (Result, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, pushCall{gateway: gateway, msg: m, uids: append([]int64(nil), uids...)})
	if err := f.errs[gateway]; err != nil {
		return Result{}, err
	}
	return f.result, nil
}

func (f *fakeClient) snapshot() []pushCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pushCall(nil), f.calls...)
}

// ---------- helpers ----------

func testConfig() Config {
	return Config{
		LookupBatch:  500,
		PushTimeout:  time.Second,
		RouteTimeout: time.Second,
		RetryBudget:  time.Second,
		Logger:       testLogger(),
	}
}

func newFanout(t *testing.T, mem GroupMembers, pres *fakePresence, cli *fakeClient, cfg Config) *Fanout {
	t.Helper()
	f, err := NewFanout(mem, pres, cli, cfg)
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	return f
}

func msg(convID string, seq int64, sender int64) seqmsg.Message {
	return seqmsg.Message{Conv: convID, Seq: seq, Sender: sender, Body: []byte("hi"), Ts: 1_700_000_000_000}
}

// ---------- tests ----------

// TestDeliverPairChatSkipsDB 单聊不查库:conv_id 里就写着双方 uid。
func TestDeliverPairChatSkipsDB(t *testing.T) {
	mem := &fakeMembers{}
	pres := &fakePresence{byUID: map[int64][]string{1001: {"gw1"}, 1002: {"gw1"}}}
	cli := &fakeClient{result: Result{Delivered: 1}}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("p:1001:1002", 5, 1001)); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if n := mem.callCount(); n != 0 {
		t.Fatalf("ActiveMembers called %d times, want 0 for a pair chat", n)
	}

	calls := cli.snapshot()
	if len(calls) != 1 || calls[0].gateway != "gw1" {
		t.Fatalf("calls = %+v, want one push to gw1", calls)
	}
	got := calls[0].uids
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	if len(got) != 2 || got[0] != 1001 || got[1] != 1002 {
		t.Fatalf("uids = %v, want [1001 1002]", got)
	}
}

func TestDeliverGroupQueriesMembers(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2, 3}}}
	pres := &fakePresence{byUID: map[int64][]string{1: {"gw1"}, 3: {"gw1"}}}
	cli := &fakeClient{result: Result{Delivered: 1}}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("g:1", 7, 1)); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if n := mem.callCount(); n != 1 {
		t.Fatalf("ActiveMembers called %d times, want 1", n)
	}
	// uid 2 不在线:不该出现在任何推送里。
	calls := cli.snapshot()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	sort.Slice(calls[0].uids, func(i, j int) bool { return calls[0].uids[i] < calls[0].uids[j] })
	if got := calls[0].uids; len(got) != 2 || got[0] != 1 || got[1] != 3 {
		t.Fatalf("uids = %v, want [1 3]", got)
	}
}

// TestDeliverFansOutToEveryGateway 一个用户多端连在不同网关时,每台网关各推一次。
func TestDeliverFansOutToEveryGateway(t *testing.T) {
	mem := &fakeMembers{}
	pres := &fakePresence{byUID: map[int64][]string{7: {"gw1", "gw2"}}}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("p:7:8", 1, 7)); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	calls := cli.snapshot()
	if len(calls) != 2 {
		t.Fatalf("calls = %d, want 2 (one per gateway)", len(calls))
	}
	seen := map[string]bool{}
	for _, c := range calls {
		seen[c.gateway] = true
		if len(c.uids) != 1 || c.uids[0] != 7 {
			t.Fatalf("gateway %s got uids %v, want [7]", c.gateway, c.uids)
		}
	}
	if !seen["gw1"] || !seen["gw2"] {
		t.Fatalf("gateways = %v, want gw1 and gw2", seen)
	}
}

// TestDeliverBatchesPresence 一条万人大群不该一次查完:单个 pipeline 的响应
// 是十万级的 field,内存与延迟都不可控。
func TestDeliverBatchesPresence(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2, 3, 4, 5}}}
	pres := &fakePresence{}
	cli := &fakeClient{}
	cfg := testConfig()
	cfg.LookupBatch = 2
	f := newFanout(t, mem, pres, cli, cfg)

	if err := f.Deliver(context.Background(), msg("g:1", 1, 1)); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	// 只断言「切成几片、每片多大」,不断言切片顺序:并发查完的先后是
	// 不确定的,原来的 [2,2,1] 顺序断言在并发下会随机变红。
	got := pres.batchSizes()
	slices.Sort(got)
	want := []int{1, 2, 2}
	if !slices.Equal(got, want) {
		t.Fatalf("batches = %v, want %v", got, want)
	}
}

// 并发查 presence 不能漏 uid,也不能重复查 —— 漏了会少推人,重复了是
// 白打 Redis(而且 TTL 续期路径上重复读没有副作用,但计数会虚高)。
func TestLookupsCoversAllUIDsOnce(t *testing.T) {
	const n = 2000
	members := make([]int64, n)
	gws := make(map[int64][]string, n)
	for i := range members {
		uid := int64(i + 1)
		members[i] = uid
		gws[uid] = []string{"gw-a:9091"}
	}
	mem := &fakeMembers{byID: map[string][]int64{"g:big": members}}
	pres := &fakePresence{byUID: gws}
	cfg := testConfig()
	cfg.LookupBatch = 128
	cfg.LookupConcurrency = 7 // 故意用不整除的并发度
	f := newFanout(t, mem, pres, &fakeClient{}, cfg)

	routes, err := f.routes(context.Background(), members)
	if err != nil {
		t.Fatalf("routes: %v", err)
	}

	seen := pres.allUIDs()
	if len(seen) != n {
		t.Fatalf("查出 %d 个 uid, want %d(不重不漏)", len(seen), n)
	}
	slices.Sort(seen)
	if !slices.Equal(seen, members) {
		t.Fatalf("uid 集合不一致")
	}
	if len(routes["gw-a:9091"]) != n {
		t.Fatalf("gw-a 收到 %d 个 uid, want %d", len(routes["gw-a:9091"]), n)
	}
}

// 单片时不走并发路径。用「批次数量」间接验证:如果实现把单片也切成
// 并发,批次仍然是 1,所以这里断言的是结果而不是内部结构 —— 真正的
// 保护是代码里那个 batches <= 1 的提前返回。
func TestLookupsSingleBatch(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2, 3}}}
	pres := &fakePresence{byUID: map[int64][]string{
		1: {"gw:9091"}, 2: {"gw:9091"},
	}}
	cfg := testConfig()
	cfg.LookupBatch = 500
	f := newFanout(t, mem, pres, &fakeClient{}, cfg)

	routes, err := f.routes(context.Background(), []int64{1, 2, 3})
	if err != nil {
		t.Fatalf("routes: %v", err)
	}
	if got := pres.batchSizes(); !slices.Equal(got, []int{3}) {
		t.Fatalf("batches = %v, want [3]", got)
	}
	if len(routes["gw:9091"]) != 2 {
		t.Fatalf("gw 收到 %d 个 uid, want 2", len(routes["gw:9091"]))
	}
}

// 一个批次失败就该整体失败,而且其余批次要被取消 —— 不需要等它们跑完。
func TestLookupsFailsFast(t *testing.T) {
	errBoom := errors.New("redis down")
	members := make([]int64, 4000)
	for i := range members {
		members[i] = int64(i + 1)
	}
	mem := &fakeMembers{byID: map[string][]int64{"g:big": members}}
	pres := &fakePresence{err: errBoom}
	cfg := testConfig()
	cfg.LookupBatch = 100
	f := newFanout(t, mem, pres, &fakeClient{}, cfg)

	_, err := f.routes(context.Background(), members)
	if !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want %v", err, errBoom)
	}
}

func TestDeliverAllOffline(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2}}}
	pres := &fakePresence{} // 谁都不在线
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("g:1", 1, 1)); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if len(cli.snapshot()) != 0 {
		t.Fatal("pushed to nobody, want zero calls")
	}
	// 全员离线是常态,要能从计数里看出来(而不是和「空群」混为一谈)。
	if got := f.Stats().NoRoute; got != 1 {
		t.Fatalf("NoRoute = %d, want 1", got)
	}
	if got := f.Stats().Messages; got != 1 {
		t.Fatalf("Messages = %d, want 1 (no-route still counts as handled)", got)
	}
}

func TestDeliverEmptyGroupIsNotAnError(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": nil}}
	pres := &fakePresence{}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("g:1", 1, 1)); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if got := f.Stats().Messages; got != 0 {
		t.Fatalf("Messages = %d, want 0 (empty group is skipped)", got)
	}
	if got := pres.batchSizes(); len(got) != 0 {
		t.Fatalf("presence queried %v times, want 0", got)
	}
}

// TestDeliverPushFailureOnlyCounts 推给某台网关失败不影响其他网关,也不让
// 整条消息变成可重试错误 —— 其他网关已经收到了,重试只会造成重复推送。
func TestDeliverPushFailureOnlyCounts(t *testing.T) {
	mem := &fakeMembers{}
	pres := &fakePresence{byUID: map[int64][]string{7: {"gw1"}, 8: {"gw2"}}}
	cli := &fakeClient{
		errs:   map[string]error{"gw1": errors.New("connection refused")},
		result: Result{Delivered: 1},
	}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("p:7:8", 1, 7)); err != nil {
		t.Fatalf("deliver must not fail on a push error, got %v", err)
	}
	s := f.Stats()
	if s.PushErrors != 1 {
		t.Fatalf("PushErrors = %d, want 1", s.PushErrors)
	}
	if s.Delivered != 1 {
		t.Fatalf("Delivered = %d, want 1 (gw2 still went through)", s.Delivered)
	}
}

// TestDeliverMemberErrorIsRetryable 查不到收件人 = 这条一条都没推,重试有意义。
func TestDeliverMemberErrorIsRetryable(t *testing.T) {
	mem := &fakeMembers{err: errors.New("pg down")}
	pres := &fakePresence{}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("g:1", 1, 1)); err == nil {
		t.Fatal("want error when members cannot be loaded")
	}
	if f.Stats().RouteErrors != 1 {
		t.Fatalf("RouteErrors = %d, want 1", f.Stats().RouteErrors)
	}
}

func TestDeliverPresenceErrorIsRetryable(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1}}}
	pres := &fakePresence{err: errors.New("redis down")}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.Deliver(context.Background(), msg("g:1", 1, 1)); err == nil {
		t.Fatal("want error when presence cannot be queried")
	}
	if len(cli.snapshot()) != 0 {
		t.Fatal("must not push anything when routing failed")
	}
}

func TestDeliverRejectsEmptyArgs(t *testing.T) {
	if _, err := NewFanout(nil, &fakePresence{}, &fakeClient{}, testConfig()); err == nil {
		t.Fatal("want error for nil GroupMembers")
	}
	if _, err := NewFanout(&fakeMembers{}, nil, &fakeClient{}, testConfig()); err == nil {
		t.Fatal("want error for nil Presence")
	}
	if _, err := NewFanout(&fakeMembers{}, &fakePresence{}, nil, testConfig()); err == nil {
		t.Fatal("want error for nil Client")
	}
}

// TestDeliverPassesMessageIntact 消息字段必须原样到客户端:kind 决定 body 是
// 用户内容还是 ConvEvent,错一个字客户端就整条丢弃。
func TestDeliverPassesMessageIntact(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:9": {7}}}
	pres := &fakePresence{byUID: map[int64][]string{7: {"gw1"}}}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	m := seqmsg.Message{
		Conv: "g:9", Seq: 42, Sender: 1001, Kind: "conv_event",
		Body: []byte("payload"), Ts: 1_700_000_000_123, RawOffset: 88,
	}
	if err := f.Deliver(context.Background(), m); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	got := cli.snapshot()[0].msg
	if got.Conv != m.Conv || got.Seq != m.Seq || got.Sender != m.Sender ||
		got.Kind != m.Kind || string(got.Body) != string(m.Body) ||
		got.Ts != m.Ts || got.RawOffset != m.RawOffset {
		t.Fatalf("message = %+v, want %+v", got, m)
	}
}

func TestNextBackoff(t *testing.T) {
	cases := []struct{ in, want time.Duration }{
		{0, 100 * time.Millisecond},
		{100 * time.Millisecond, 200 * time.Millisecond},
		{2 * time.Second, 4 * time.Second},
		{4 * time.Second, 5 * time.Second}, // 封顶
		{5 * time.Second, 5 * time.Second},
	}
	for _, c := range cases {
		if got := nextBackoff(c.in); got != c.want {
			t.Fatalf("nextBackoff(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

// TestDeliverConvEventReachesTarget 退群/被踢的人已经不在成员表里,但他必须
// 收到那条事件 —— 否则客户端会一直显示一个他其实已经不在的群。
func TestDeliverConvEventReachesTarget(t *testing.T) {
	// 成员表里只剩 1 和 2:9 刚被踢掉。
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2}}}
	pres := &fakePresence{byUID: map[int64][]string{1: {"gw1"}, 2: {"gw1"}, 9: {"gw1"}}}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	body, err := proto.Marshal(&convv1.ConvEvent{
		Type:      convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_KICKED,
		ConvId:    "g:1",
		ActorUid:  1,
		TargetUid: 9,
	})
	if err != nil {
		t.Fatalf("marshal event: %v", err)
	}
	m := seqmsg.Message{
		Conv: "g:1", Seq: 5, Sender: 1, Kind: "conv_event", Body: body,
	}
	if err := f.Deliver(context.Background(), m); err != nil {
		t.Fatalf("deliver: %v", err)
	}

	calls := cli.snapshot()
	if len(calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(calls))
	}
	got := calls[0].uids
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	if len(got) != 3 || got[0] != 1 || got[1] != 2 || got[2] != 9 {
		t.Fatalf("uids = %v, want [1 2 9] (target must be included)", got)
	}
}

// TestDeliverUserMessageDoesNotAddSender 普通消息不该有这种扩展:发送者本来
// 就是成员,额外加人会让「谁能收到」出现第二个规则。
func TestDeliverUserMessageDoesNotAddSender(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2}}}
	pres := &fakePresence{byUID: map[int64][]string{1: {"gw1"}, 2: {"gw1"}, 99: {"gw1"}}}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	m := seqmsg.Message{Conv: "g:1", Seq: 5, Sender: 99, Body: []byte("hi")}
	if err := f.Deliver(context.Background(), m); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	got := cli.snapshot()[0].uids
	if len(got) != 2 || !slices.Contains(got, 1) || !slices.Contains(got, 2) {
		t.Fatalf("uids = %v, want [1 2]", got)
	}
}

// 这是唯一能证明「并发真的发生」的测试:上面的正确性测试在串行实现下
// 同样全绿,只有观测在飞数量才能区分两者。
func TestLookupsRunsConcurrently(t *testing.T) {
	members := make([]int64, 4000)
	for i := range members {
		members[i] = int64(i + 1)
	}
	mem := &fakeMembers{byID: map[string][]int64{"g:big": members}}
	pres := &fakePresence{delay: 2 * time.Millisecond}
	cfg := testConfig()
	cfg.LookupBatch = 100 // 40 批
	cfg.LookupConcurrency = 4
	f := newFanout(t, mem, pres, &fakeClient{}, cfg)

	if _, err := f.routes(context.Background(), members); err != nil {
		t.Fatalf("routes: %v", err)
	}
	// 4 路并发下峰值应当达到 4;断言 >= 2 是为了不依赖调度精度,
	// 只要能证明「不止一个在飞」就说明并发路径生效了。
	if got := pres.peak.Load(); got < 2 {
		t.Fatalf("峰值并发 = %d,并发没有生效", got)
	}
}

// 并发度配成 1 时应当退化成串行 —— 排查问题时需要这个开关。
func TestLookupsConcurrencyOne(t *testing.T) {
	members := make([]int64, 500)
	for i := range members {
		members[i] = int64(i + 1)
	}
	mem := &fakeMembers{byID: map[string][]int64{"g:big": members}}
	pres := &fakePresence{delay: time.Millisecond}
	cfg := testConfig()
	cfg.LookupBatch = 100
	cfg.LookupConcurrency = 1
	f := newFanout(t, mem, pres, &fakeClient{}, cfg)

	if _, err := f.routes(context.Background(), members); err != nil {
		t.Fatalf("routes: %v", err)
	}
	if got := pres.peak.Load(); got != 1 {
		t.Fatalf("并发度配成 1,峰值却是 %d", got)
	}
}

// recordingObserver 记录观测到的阶段名,用于验证埋点覆盖。
type recordingObserver struct {
	mu     sync.Mutex
	stages []string
}

func (o *recordingObserver) Observe(stage string, _ time.Duration) {
	o.mu.Lock()
	o.stages = append(o.stages, stage)
	o.mu.Unlock()
}

func (o *recordingObserver) seen() map[string]bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make(map[string]bool, len(o.stages))
	for _, s := range o.stages {
		out[s] = true
	}
	return out
}

// TestDeliverObservesStages 验证阶段观测覆盖 recipients/routes/push/total。
//
// 这是「pusher 慢在哪」的唯一直接证据:端到端 push 延迟分不出是查在线、
// 查成员还是网关 RPC 慢。
func TestDeliverObservesStages(t *testing.T) {
	obs := &recordingObserver{}
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1}}}
	pres := &fakePresence{byUID: map[int64][]string{1: {"gw1"}}}
	cli := &fakeClient{result: Result{Delivered: 1}}
	f := newFanout(t, mem, pres, cli, Config{Observer: obs})

	err := f.Deliver(context.Background(), seqmsg.Message{Conv: "g:1", Seq: 1, Sender: 1})
	if err != nil {
		t.Fatalf("deliver: %v", err)
	}
	got := obs.seen()
	for _, stage := range []string{StageRecipients, StageRoutes, StagePush, StageTotal} {
		if !got[stage] {
			t.Fatalf("缺少阶段观测 %q,已有 %v", stage, got)
		}
	}
}

// TestDeliverBatchObservesStages 验证批量路径同样有观测(否则群消息的
// 诊断会缺一块)。
func TestDeliverBatchObservesStages(t *testing.T) {
	obs := &recordingObserver{}
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1}}}
	pres := &fakePresence{byUID: map[int64][]string{1: {"gw1"}}}
	cli := &fakeClient{result: Result{Delivered: 1}}
	f := newFanout(t, mem, pres, cli, Config{Observer: obs})

	err := f.DeliverBatch(context.Background(), []seqmsg.Message{
		{Conv: "g:1", Seq: 1, Sender: 1},
		{Conv: "g:1", Seq: 2, Sender: 1},
	})
	if err != nil {
		t.Fatalf("deliver batch: %v", err)
	}
	got := obs.seen()
	for _, stage := range []string{StageRecipients, StageRoutes, StagePush, StageTotal} {
		if !got[stage] {
			t.Fatalf("batch 缺少阶段观测 %q,已有 %v", stage, got)
		}
	}
}
