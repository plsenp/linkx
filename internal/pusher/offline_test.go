package pusher

import (
	"strings"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/seqmsg"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
	offlinev1 "github.com/plsenp/linkx/proto/linkx/offline/v1"
)

// fakeOffline 记录发出的事件,供断言。
type fakeOffline struct {
	mu     sync.Mutex
	events []*offlinev1.OfflineEvent
}

func (f *fakeOffline) Publish(ev *offlinev1.OfflineEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, proto.Clone(ev).(*offlinev1.OfflineEvent))
}

func (f *fakeOffline) snapshot() []*offlinev1.OfflineEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*offlinev1.OfflineEvent(nil), f.events...)
}

func textBody(text string, mentions ...int64) []byte {
	return mustMarshal(&msgv1.Content{Body: &msgv1.Content_Text{
		Text: &msgv1.Text{Text: text, Mention: mentions},
	}})
}

func mustMarshal(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		panic(err)
	}
	return b
}

func TestPreview(t *testing.T) {
	cases := []struct {
		name string
		body []byte
		want string
	}{
		{"empty", nil, "[消息]"},
		{"malformed", []byte{0xff}, "[消息]"},
		{"text", textBody("你好,在吗"), "你好,在吗"},
		{"text truncated", textBody(strings.Repeat("一二三四五六七八九十", 5)), strings.Repeat("一二三四五六七八九十", 4) + "…"},
		{"image", mustMarshal(&msgv1.Content{Body: &msgv1.Content_Image{Image: &msgv1.Image{Url: "u"}}}), "[图片]"},
		{"file named", mustMarshal(&msgv1.Content{Body: &msgv1.Content_File{File: &msgv1.File{Url: "u", Name: "报告.pdf"}}}), "[文件] 报告.pdf"},
		{"file unnamed", mustMarshal(&msgv1.Content{Body: &msgv1.Content_File{File: &msgv1.File{Url: "u"}}}), "[文件]"},
		{"audio", mustMarshal(&msgv1.Content{Body: &msgv1.Content_Audio{Audio: &msgv1.Audio{Url: "u"}}}), "[语音]"},
		{"video", mustMarshal(&msgv1.Content{Body: &msgv1.Content_Video{Video: &msgv1.Video{Url: "u"}}}), "[视频]"},
		{"card", mustMarshal(&msgv1.Content{Body: &msgv1.Content_Card{Card: &msgv1.Card{Title: "待审批:报销"}}}), "待审批:报销"},
		{"custom", mustMarshal(&msgv1.Content{Body: &msgv1.Content_Custom{Custom: &msgv1.Custom{Type: "x", Payload: []byte("y")}}}), "[消息]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := Preview(tc.body)
			if got != tc.want {
				t.Fatalf("Preview = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestPreviewMentions(t *testing.T) {
	_, mentions := Preview(textBody("@bob 看下", 1002, 1003))
	if len(mentions) != 2 || mentions[0] != 1002 || mentions[1] != 1003 {
		t.Fatalf("mentions = %v, want [1002 1003]", mentions)
	}
	// 非文本不带 mention。
	if _, m := Preview(mustMarshal(&msgv1.Content{
		Body: &msgv1.Content_Image{Image: &msgv1.Image{Url: "u"}},
	})); len(m) != 0 {
		t.Fatalf("图片不该有 mention: %v", m)
	}
}

func TestOfflineUids(t *testing.T) {
	uids := []int64{1, 2, 3, 4}
	routes := map[string][]int64{"gw-a": {1, 3}, "gw-b": {4}}
	got := offlineUids(uids, routes)
	if len(got) != 1 || got[0] != 2 {
		t.Fatalf("offlineUids = %v, want [2]", got)
	}
	// 全员离线。
	if got := offlineUids(uids, nil); len(got) != 4 {
		t.Fatalf("全员离线 = %v, want 4 个", got)
	}
	// 全员在线。
	if got := offlineUids(uids, map[string][]int64{"gw": uids}); len(got) != 0 {
		t.Fatalf("全员在线 = %v, want 空", got)
	}
}

// TestDeliverSendsOfflineEvent:单聊里一方在线一方离线,只给离线方发事件。
func TestDeliverSendsOfflineEvent(t *testing.T) {
	off := &fakeOffline{}
	mem := &fakeMembers{byID: map[string][]int64{}}
	mem.byID["p:1001:1002"] = []int64{1001, 1002}
	// 1001 在线,1002 离线。
	pres := &fakePresence{byUID: map[int64][]string{1001: {"gw1"}}}
	cli := &fakeClient{}
	cfg := testConfig()
	cfg.Offline = off
	f := newFanout(t, mem, pres, cli, cfg)

	if err := f.Deliver(t.Context(), seqmsg.Message{
		Conv:   "p:1001:1002",
		Seq:    7,
		Sender: 1001,
		Body:   textBody("@1002 看下", 1002),
		Ts:     1_700_000_000_000,
	}); err != nil {
		t.Fatalf("deliver: %v", err)
	}

	evs := off.snapshot()
	if len(evs) != 1 {
		t.Fatalf("离线事件数 = %d, want 1(只发给 offline 的 1002)", len(evs))
	}
	ev := evs[0]
	if ev.GetUid() != 1002 || ev.GetConv() != "p:1001:1002" || ev.GetSeq() != 7 {
		t.Fatalf("事件 = %+v", ev)
	}
	if ev.GetPreview() != "@1002 看下" {
		t.Fatalf("preview = %q", ev.GetPreview())
	}
	if !ev.GetMention() {
		t.Fatalf("1002 被 @,mention 应为 true")
	}
	if ev.GetSender() != 1001 || ev.GetTs() != 1_700_000_000_000 || ev.GetCount() != 1 {
		t.Fatalf("事件字段 = %+v", ev)
	}

	// 全员在线时不发事件。
	pres.byUID[1002] = []string{"gw2"}
	off.mu.Lock()
	off.events = nil
	off.mu.Unlock()
	if err := f.Deliver(t.Context(), seqmsg.Message{Conv: "p:1001:1002", Seq: 8, Sender: 1001, Body: textBody("hi")}); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if n := len(off.snapshot()); n != 0 {
		t.Fatalf("全员在线仍有 %d 条事件", n)
	}
}

// TestDeliverOfflineSkipsNonMessageKinds:conv_event / revoke 不产生触达。
func TestDeliverOfflineSkipsNonMessageKinds(t *testing.T) {
	off := &fakeOffline{}
	mem := &fakeMembers{byID: map[string][]int64{"c1": {1001, 1002}}}
	pres := &fakePresence{byUID: map[int64][]string{}}
	cli := &fakeClient{}
	cfg := testConfig()
	cfg.Offline = off
	f := newFanout(t, mem, pres, cli, cfg)

	for _, kind := range []string{"conv_event", "revoke", "read"} {
		if err := f.Deliver(t.Context(), seqmsg.Message{
			Conv: "c1", Seq: 1, Sender: 1001, Kind: kind, Body: textBody("x"),
		}); err != nil {
			t.Fatalf("deliver %s: %v", kind, err)
		}
	}
	if n := len(off.snapshot()); n != 0 {
		t.Fatalf("系统事件不该触达,却发了 %d 条", n)
	}
}

// TestDeliverBatchSendsOnlyLatest:一批里只对最新一条用户消息发事件。
func TestDeliverBatchSendsOnlyLatest(t *testing.T) {
	off := &fakeOffline{}
	mem := &fakeMembers{byID: map[string][]int64{"c1": {1001, 1002}}}
	pres := &fakePresence{byUID: map[int64][]string{}} // 全员离线
	cli := &fakeClient{}
	cfg := testConfig()
	cfg.Offline = off
	f := newFanout(t, mem, pres, cli, cfg)

	batch := []seqmsg.Message{
		{Conv: "c1", Seq: 1, Sender: 1001, Body: textBody("一")},
		{Conv: "c1", Seq: 2, Sender: 1001, Body: textBody("二")},
		{Conv: "c1", Seq: 3, Sender: 1001, Body: textBody("三")},
	}
	if err := f.DeliverBatch(t.Context(), batch); err != nil {
		t.Fatalf("deliver batch: %v", err)
	}
	evs := off.snapshot()
	// 每个收件人一条,seq 取批内最新。
	if len(evs) != 2 {
		t.Fatalf("事件数 = %d, want 2(两个收件人各一条)", len(evs))
	}
	for _, ev := range evs {
		if ev.GetSeq() != 3 {
			t.Fatalf("uid=%d 的 seq = %d, want 3(最新)", ev.GetUid(), ev.GetSeq())
		}
	}
	if f.Stats().OfflineEvents != 2 {
		t.Fatalf("OfflineEvents = %d, want 2", f.Stats().OfflineEvents)
	}
}

// TestNotifyOfflineWithoutPublisher:nil 发布端时不 panic、不计数。
func TestNotifyOfflineWithoutPublisher(t *testing.T) {
	mem := &fakeMembers{byID: map[string][]int64{"c1": {1001, 1002}}}
	pres := &fakePresence{byUID: map[int64][]string{}}
	f := newFanout(t, mem, pres, &fakeClient{}, testConfig())
	if err := f.Deliver(t.Context(), seqmsg.Message{Conv: "c1", Seq: 1, Sender: 1001, Body: textBody("x")}); err != nil {
		t.Fatalf("deliver: %v", err)
	}
	if f.Stats().OfflineEvents != 0 {
		t.Fatalf("没有发布端却计了数")
	}
}
