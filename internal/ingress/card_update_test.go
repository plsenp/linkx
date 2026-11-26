package ingress

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/seqmsg"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// cardTarget 构造一条卡片消息行。
func cardTarget(seq, sender int64, cardID string) seqmsg.Message {
	body, _ := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Card{Card: &msgv1.Card{Title: "待审批", CardId: cardID}},
	})
	return seqmsg.Message{Conv: revokeConv, Seq: seq, Sender: sender, Body: body}
}

func newCardUpdateRules(tg TargetLoader) *CardUpdateRules {
	return NewCardUpdateRules(CardUpdateRulesConfig{
		Targets: tg,
		Sleep:   func(context.Context, time.Duration) {},
	})
}

func cardUpdateReq(seq int64, cardID string) *ingressv1.UpdateCardStateRequest {
	return &ingressv1.UpdateCardStateRequest{
		Conv:      revokeConv,
		TargetSeq: seq,
		CardId:    cardID,
		Revision:  100,
		State:     msgv1.CardState_CARD_STATE_APPROVED,
		Cmid:      "card-1",
	}
}

func TestCardUpdateRules(t *testing.T) {
	t.Run("卡片消息通过", func(t *testing.T) {
		tg := &fakeTargets{rows: map[int64]seqmsg.Message{7: cardTarget(7, 2001, "task-1")}}
		r := newCardUpdateRules(tg)
		got, err := r.Check(context.Background(), cardUpdateReq(7, "task-1"))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if got.Seq != 7 || got.Sender != 2001 {
			t.Fatalf("target = %+v", got)
		}
	})

	t.Run("不是卡片消息:拒绝", func(t *testing.T) {
		body, _ := proto.Marshal(&msgv1.Content{
			Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: "hi"}},
		})
		tg := &fakeTargets{rows: map[int64]seqmsg.Message{
			7: {Conv: revokeConv, Seq: 7, Sender: 2001, Body: body},
		}}
		_, err := newCardUpdateRules(tg).Check(context.Background(), cardUpdateReq(7, "task-1"))
		var rej *BusiRejection
		if !errors.As(err, &rej) {
			t.Fatalf("want BusiRejection, got %v", err)
		}
	})

	t.Run("card_id 不一致:拒绝", func(t *testing.T) {
		tg := &fakeTargets{rows: map[int64]seqmsg.Message{7: cardTarget(7, 2001, "task-1")}}
		_, err := newCardUpdateRules(tg).Check(context.Background(), cardUpdateReq(7, "task-2"))
		var rej *BusiRejection
		if !errors.As(err, &rej) {
			t.Fatalf("want BusiRejection, got %v", err)
		}
	})

	t.Run("非用户消息(conv_event):拒绝", func(t *testing.T) {
		tg := &fakeTargets{rows: map[int64]seqmsg.Message{
			7: {Conv: revokeConv, Seq: 7, Sender: 2001, Kind: deliver.KindConvEvent},
		}}
		_, err := newCardUpdateRules(tg).Check(context.Background(), cardUpdateReq(7, "task-1"))
		var rej *BusiRejection
		if !errors.As(err, &rej) {
			t.Fatalf("want BusiRejection, got %v", err)
		}
	})

	t.Run("等落库后重试成功", func(t *testing.T) {
		tg := &fakeTargets{
			rows:    map[int64]seqmsg.Message{7: cardTarget(7, 2001, "task-1")},
			missing: 2, // 前两次查不到
		}
		got, err := newCardUpdateRules(tg).Check(context.Background(), cardUpdateReq(7, "task-1"))
		if err != nil {
			t.Fatalf("Check: %v", err)
		}
		if got.Seq != 7 {
			t.Fatalf("target = %+v", got)
		}
	})
}

// UpdateCardState 的投递:Kind=card_update,body 是 CardUpdate。
func TestServiceUpdateCardState(t *testing.T) {
	tg := &fakeTargets{rows: map[int64]seqmsg.Message{7: cardTarget(7, 2001, "task-1")}}
	fd := &fakeDeliverer{}
	svc := NewService(ServiceConfig{
		Deliverer:        fd,
		CardUpdatePolicy: newCardUpdateRules(tg),
	})
	resp, err := svc.UpdateCardState(context.Background(), &ingressv1.UpdateCardStateRequest{
		Conv:      revokeConv,
		TargetSeq: 7,
		CardId:    "task-1",
		Revision:  42,
		State:     msgv1.CardState_CARD_STATE_REJECTED,
		Cmid:      "card-update-1",
		UpdatedBy: 1001,
	})
	if err != nil {
		t.Fatalf("UpdateCardState: %v", err)
	}
	if resp.GetOk() == nil {
		t.Fatalf("resp = %+v", resp)
	}
	if len(fd.calls) != 1 {
		t.Fatalf("deliver calls = %d", len(fd.calls))
	}
	out := fd.calls[0]
	if out.Kind != deliver.KindCardUpdate || out.Conv != revokeConv || out.Sender != "2001" {
		t.Fatalf("outbound = %+v", out)
	}
	var cu msgv1.CardUpdate
	if err := proto.Unmarshal(out.Body, &cu); err != nil {
		t.Fatalf("解 card_update: %v", err)
	}
	if cu.TargetSeq != 7 || cu.CardId != "task-1" || cu.Revision != 42 ||
		cu.State != msgv1.CardState_CARD_STATE_REJECTED || cu.UpdatedBy != 1001 {
		t.Fatalf("card_update = %+v", &cu)
	}
	if cu.UpdatedAtMs <= 0 {
		t.Fatalf("updated_at_ms 未填")
	}
}

// 目标不存在:业务拒绝(不写流)。
func TestServiceUpdateCardStateTargetMissing(t *testing.T) {
	fd := &fakeDeliverer{}
	svc := NewService(ServiceConfig{
		Deliverer:        fd,
		CardUpdatePolicy: newCardUpdateRules(&fakeTargets{rows: map[int64]seqmsg.Message{}}),
	})
	// 一次查询等不到 → ErrTargetNotStored 包装成 Unavailable(可重试)。
	if _, err := svc.UpdateCardState(context.Background(), cardUpdateReq(99, "task-1")); err == nil {
		t.Fatal("目标不存在应该报错")
	}
	if len(fd.calls) != 0 {
		t.Fatalf("不应写流: %+v", fd.calls)
	}
}
