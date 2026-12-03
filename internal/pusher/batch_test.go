package pusher

import (
	"context"
	"encoding/binary"
	"slices"
	"sort"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/seqmsg"
	"github.com/plsenp/linkx/internal/sequencer"
)

// record 造一条 kafka-seq 记录。kind 为空表示用户消息。
func record(convID string, seq int64, kind string) *kgo.Record {
	seqB := make([]byte, 8)
	binary.BigEndian.PutUint64(seqB, uint64(seq))

	r := &kgo.Record{
		Topic: "kafka-seq",
		Key:   []byte(convID),
		Value: []byte("body"),
		Headers: []kgo.RecordHeader{
			{Key: sequencer.HdrSeq, Value: seqB},
			// sender 是十进制字符串,不是二进制 —— seqmsg.Parse 用
			// strconv.ParseInt 读它。
			{Key: sequencer.HdrSender, Value: []byte("1001")},
		},
	}
	if kind != "" {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: sequencer.HdrKind, Value: []byte(kind)})
	}
	return r
}

func fetches(recs ...*kgo.Record) kgo.Fetches {
	return kgo.Fetches{{
		Topics: []kgo.FetchTopic{{
			Topic: "kafka-seq",
			Partitions: []kgo.FetchPartition{{
				Partition: 0,
				Records:   recs,
			}},
		}},
	}}
}

// msgSeqs 反回按调用顺序记录的推送 seq。
func (f *fakeClient) msgSeqs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]int64, len(f.calls))
	for i, c := range f.calls {
		out[i] = c.msg.Seq
	}
	return out
}

// 一次 poll 里同一会话的连续用户消息应当合并成一批:收件人和在线状态
// 各只算一次。这是攒批的全部意义。
func TestProcessBatchesSameConv(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2}}}
	pres := &fakePresence{byUID: map[int64][]string{
		1: {"gw:9091"}, 2: {"gw:9091"},
	}}
	cli := &fakeClient{}
	c := &Consumer{fan: newFanout(t, mem, pres, cli, testConfig()), log: testLogger()}

	recs, msgs := c.decode(fetches(
		record("g:1", 1, ""),
		record("g:1", 2, ""),
		record("g:1", 3, ""),
	))
	if len(recs) != 3 {
		t.Fatalf("返回 %d 条记录, want 3(整批都要返回用于提交)", len(recs))
	}
	if _, err := c.processMessages(context.Background(), msgs); err != nil {
		t.Fatalf("process: %v", err)
	}
	if n := mem.callCount(); n != 1 {
		t.Fatalf("成员查询 %d 次, want 1", n)
	}
	if n := len(pres.batchSizes()); n != 1 {
		t.Fatalf("presence 查询 %d 次, want 1", n)
	}
	if got := cli.msgSeqs(); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("推送 seq = %v, want [1 2 3](顺序必须保持)", got)
	}
}

// 会话事件必须切断批:它会失效成员缓存,事件前后的消息收件人可能不同。
func TestProcessSplitsOnConvEvent(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2}}}
	pres := &fakePresence{byUID: map[int64][]string{
		1: {"gw:9091"}, 2: {"gw:9091"},
	}}
	cli := &fakeClient{}
	c := &Consumer{fan: newFanout(t, mem, pres, cli, testConfig()), log: testLogger()}

	_, msgs := c.decode(fetches(
		record("g:1", 1, ""),
		record("g:1", 2, ""),
		record("g:1", 3, deliver.KindConvEvent),
		record("g:1", 4, ""),
	))
	if _, err := c.processMessages(context.Background(), msgs); err != nil {
		t.Fatalf("process: %v", err)
	}

	// 三段:[1,2] / 事件 3 / [4],成员查询各一次。
	if n := mem.callCount(); n != 3 {
		t.Fatalf("成员查询 %d 次, want 3(事件前后要断开)", n)
	}
	if got := cli.msgSeqs(); !slices.Equal(got, []int64{1, 2, 3, 4}) {
		t.Fatalf("推送 seq = %v, want [1 2 3 4]", got)
	}
}

// 不同会话不能合并 —— 收件人是两批人。同一会话的记录即使被其他会话的
// 记录交错(一次 poll 是多分区的合并结果,这是常态),也必须归到同一组:
// 组内有序,跨组可以并行,不带顺序约束。
func TestProcessGroupsByConv(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{
		"g:1": {1, 2},
		"g:2": {3, 4},
	}}
	pres := &fakePresence{byUID: map[int64][]string{
		1: {"gw:9091"}, 2: {"gw:9091"}, 3: {"gw:9091"}, 4: {"gw:9091"},
	}}
	cli := &fakeClient{}
	c := &Consumer{fan: newFanout(t, mem, pres, cli, testConfig()), log: testLogger()}

	_, msgs := c.decode(fetches(
		record("g:1", 1, ""),
		record("g:2", 1, ""),
		record("g:1", 2, ""),
	))
	if _, err := c.processMessages(context.Background(), msgs); err != nil {
		t.Fatalf("process: %v", err)
	}
	if n := mem.callCount(); n != 2 {
		t.Fatalf("成员查询 %d 次, want 2(同一会话合并成一组)", n)
	}
	// 跨会话的推送顺序不做要求(并行完成顺序不定);只校验集合。
	got := append([]int64(nil), cli.msgSeqs()...)
	sort.Slice(got, func(i, j int) bool { return got[i] < got[j] })
	if !slices.Equal(got, []int64{1, 1, 2}) {
		t.Fatalf("推送 seq = %v, want 排序后 [1 1 2]", got)
	}
}

// DeliverBatch 的前置条件是「批内无事件、同一会话」。调用方违反时退回
// 逐条处理:正确但慢,不能推错人。
func TestDeliverBatchFallsBackOnEvent(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1, 2}}}
	pres := &fakePresence{byUID: map[int64][]string{
		1: {"gw:9091"}, 2: {"gw:9091"},
	}}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	msgs := []seqmsg.Message{
		msg("g:1", 1, 1001),
		{Conv: "g:1", Seq: 2, Sender: 1001, Kind: deliver.KindConvEvent, Body: []byte("x"), Ts: 1},
		msg("g:1", 3, 1001),
	}
	if err := f.DeliverBatch(context.Background(), msgs); err != nil {
		t.Fatalf("deliver batch: %v", err)
	}
	if n := mem.callCount(); n != 3 {
		t.Fatalf("成员查询 %d 次, want 3(退回逐条)", n)
	}
	if got := cli.msgSeqs(); !slices.Equal(got, []int64{1, 2, 3}) {
		t.Fatalf("推送 seq = %v, want [1 2 3]", got)
	}
}

// 空批和单条批都要能走:前者是 poll 末尾的收尾,后者是常态。
func TestDeliverBatchEdgeCases(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"g:1": {1}}}
	pres := &fakePresence{byUID: map[int64][]string{1: {"gw:9091"}}}
	cli := &fakeClient{}
	f := newFanout(t, mem, pres, cli, testConfig())

	if err := f.DeliverBatch(context.Background(), nil); err != nil {
		t.Fatalf("空批不该报错: %v", err)
	}
	if len(cli.calls) != 0 {
		t.Fatalf("空批推了 %d 次, want 0", len(cli.calls))
	}

	if err := f.DeliverBatch(context.Background(), []seqmsg.Message{msg("g:1", 1, 1001)}); err != nil {
		t.Fatalf("单条批: %v", err)
	}
	if got := cli.msgSeqs(); !slices.Equal(got, []int64{1}) {
		t.Fatalf("推送 seq = %v, want [1]", got)
	}
}
