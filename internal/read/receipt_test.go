package read

import (
	"context"
	"log/slog"
	"testing"

	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// fakePub 记录发布的事件。publishErr 模拟实现方内部失败 —— 契约要求
// MarkRead 不因此失败。
type fakePub struct {
	events []*readv1.ReadReceipt
	err    bool
}

func (f *fakePub) Publish(r *readv1.ReadReceipt) {
	if f.err {
		return
	}
	f.events = append(f.events, r)
}

func newSvcWithPub(store Reader, pub ReceiptPub) *Service {
	s, err := New(Config{Store: store, Access: accessAll{}, Receipts: pub, Logger: slog.Default()})
	if err != nil {
		panic(err)
	}
	return s
}

func TestPublishesReceiptForPair(t *testing.T) {
	pub := &fakePub{}
	store := &fakeStore{marks: map[[2]any]State{
		{"p:1001:1002", int64(1001)}: {Conv: "p:1001:1002", UID: 1001, LastSeq: 7, UpdatedTS: 1732000000000},
	}}
	s := newSvcWithPub(store, pub)
	req := &readv1.MarkReadRequest{Uid: 1001, Conv: "p:1001:1002", Seq: 7}
	if _, err := s.MarkRead(context.Background(), req); err != nil {
		t.Fatalf("mark: %v", err)
	}
	if len(pub.events) != 1 {
		t.Fatalf("events = %d, want 1", len(pub.events))
	}
	e := pub.events[0]
	if e.GetConv() != "p:1001:1002" || e.GetUid() != 1001 || e.GetSeq() != 7 {
		t.Fatalf("event = %+v", e)
	}
	if e.GetTs() != 1732000000000 {
		// ts 用落库返回的 UpdatedTS(位置真正前进的时刻),不是发送时刻。
		t.Fatalf("ts = %d, want 落库的 UpdatedTS", e.GetTs())
	}
}

func TestSkipsReceiptForGroupConv(t *testing.T) {
	pub := &fakePub{}
	s := newSvcWithPub(&fakeStore{}, pub)
	// 群会话:发布层直接过滤,事件根本不该产生。这不是推送层的责任
	// —— 群回执没有任何消费者,发出去就是白扔带宽。
	if _, err := s.MarkRead(context.Background(),
		&readv1.MarkReadRequest{Uid: 1001, Conv: "g:e2e", Seq: 3}); err != nil {
		t.Fatalf("mark: %v", err)
	}
	if len(pub.events) != 0 {
		t.Fatalf("群会话不该发回执,收到 %d 条", len(pub.events))
	}
}

func TestPublishFailureDoesNotFailMarkRead(t *testing.T) {
	pub := &fakePub{err: true}
	s := newSvcWithPub(&fakeStore{}, pub)
	resp, err := s.MarkRead(context.Background(),
		&readv1.MarkReadRequest{Uid: 1001, Conv: "p:1001:1002", Seq: 5})
	if err != nil {
		t.Fatalf("发布失败不该让 MarkRead 失败: %v", err)
	}
	if resp.GetState().GetLastSeq() != 5 {
		t.Fatalf("state = %+v", resp.GetState())
	}
}

func TestNilPubMeansNoReceipt(t *testing.T) {
	// 未配置推送通道:行为退化为纯拉取,不是错误。形态上允许这样部署。
	s := newSvcWithPub(&fakeStore{}, nil)
	if _, err := s.MarkRead(context.Background(),
		&readv1.MarkReadRequest{Uid: 1001, Conv: "p:1001:1002", Seq: 2}); err != nil {
		t.Fatalf("mark: %v", err)
	}
}
