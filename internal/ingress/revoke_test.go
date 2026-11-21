package ingress

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/seqmsg"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// fakeTargets 是一个可编程的消息表:missing 里的 seq 查不到。
//
// 用 map 而不是一次性返回,是为了验「第一次查不到、第二次查得到」这条
// 时序 —— 那正是「发完立刻撤回」的真实形状。
type fakeTargets struct {
	rows    map[int64]seqmsg.Message
	missing int // 前 N 次查询一律返回「没有」,模拟 store 还没落库
	err     error
	calls   int
}

func (f *fakeTargets) LoadTarget(_ context.Context, _ string, seq int64) (seqmsg.Message, bool, error) {
	f.calls++
	if f.err != nil {
		return seqmsg.Message{}, false, f.err
	}
	if f.calls <= f.missing {
		return seqmsg.Message{}, false, nil
	}
	m, ok := f.rows[seq]
	return m, ok, nil
}

const (
	revokeConv = "g:1"
	revokeUID  = int64(1001)
)

func target(seq, sender int64, kind string, ts int64) seqmsg.Message {
	return seqmsg.Message{Conv: revokeConv, Seq: seq, Sender: sender, Kind: kind, Ts: ts}
}

func newRevokeRules(tg TargetLoader) *RevokeRules {
	return NewRevokeRules(RevokeRulesConfig{
		Targets: tg,
		Window:  2 * time.Minute,
		// 测试里不真的等:只验证「确实重试了」,不验证等了多久。
		Sleep: func(context.Context, time.Duration) {},
	})
}

func revokeReq(uid, target int64) *ingressv1.RevokeRequest {
	return &ingressv1.RevokeRequest{Uid: uid, Device: "ios", Conv: revokeConv, Cmid: "r1", TargetSeq: target}
}

func TestRevokeRules(t *testing.T) {
	now := time.Now().UnixMilli()
	fresh := target(3, revokeUID, "", now-1000) // 一秒前发的

	t.Run("own message within window", func(t *testing.T) {
		r := newRevokeRules(&fakeTargets{rows: map[int64]seqmsg.Message{3: fresh}})
		got, err := r.Check(context.Background(), revokeReq(revokeUID, 3))
		if err != nil {
			t.Fatalf("unexpected: %v", err)
		}
		if got.Seq != 3 || got.Sender != revokeUID {
			t.Fatalf("target = %+v", got)
		}
	})

	t.Run("someone else's message is denied", func(t *testing.T) {
		r := newRevokeRules(&fakeTargets{rows: map[int64]seqmsg.Message{3: fresh}})
		_, err := r.Check(context.Background(), revokeReq(2002, 3))
		assertReject(t, err, ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED)
	})

	// 撤回一条事件等于让客户端漏掉一次状态变更;撤回一条撤回记录会让原文复活。
	// 两者都不是「一条可以消失的消息」。
	for _, kind := range []string{deliver.KindConvEvent, deliver.KindRevoke} {
		t.Run("cannot revoke a "+kind+" record", func(t *testing.T) {
			r := newRevokeRules(&fakeTargets{rows: map[int64]seqmsg.Message{
				3: target(3, revokeUID, kind, now-1000),
			}})
			_, err := r.Check(context.Background(), revokeReq(revokeUID, 3))
			assertReject(t, err, ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED)
		})
	}

	t.Run("expired", func(t *testing.T) {
		old := target(3, revokeUID, "", now-3*60*1000)
		r := newRevokeRules(&fakeTargets{rows: map[int64]seqmsg.Message{3: old}})
		_, err := r.Check(context.Background(), revokeReq(revokeUID, 3))
		assertReject(t, err, ingressv1.BusiCode_BUSI_CODE_REVOKE_EXPIRED)
	})

	// 归属判定要早于窗口判定:不是你的消息,不该顺带告诉调用方「它过期了没有」。
	t.Run("ownership is checked before the window", func(t *testing.T) {
		old := target(3, 2002, "", now-3*60*1000)
		r := newRevokeRules(&fakeTargets{rows: map[int64]seqmsg.Message{3: old}})
		_, err := r.Check(context.Background(), revokeReq(revokeUID, 3))
		assertReject(t, err, ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED)
	})

	// 「发完立刻撤回」的时序:Ack 表示 seq 已分配,落库是另一个消费者。
	t.Run("waits for the row to land", func(t *testing.T) {
		tg := &fakeTargets{rows: map[int64]seqmsg.Message{3: fresh}, missing: 2}
		r := newRevokeRules(tg)
		got, err := r.Check(context.Background(), revokeReq(revokeUID, 3))
		if err != nil {
			t.Fatalf("第三次查询才落到库,应当成功: %v", err)
		}
		if got.Seq != 3 {
			t.Fatalf("target = %+v", got)
		}
		if tg.calls != 3 {
			t.Fatalf("calls = %d, want 3", tg.calls)
		}
	})

	t.Run("still missing after all attempts is retryable", func(t *testing.T) {
		tg := &fakeTargets{rows: map[int64]seqmsg.Message{}, missing: 100}
		r := newRevokeRules(tg)
		_, err := r.Check(context.Background(), revokeReq(revokeUID, 3))
		if !errors.Is(err, ErrTargetNotStored) {
			t.Fatalf("err = %v, want ErrTargetNotStored", err)
		}
		if got := tg.calls; got != 4 {
			t.Fatalf("calls = %d, want 4(默认尝试次数)", got)
		}
	})

	t.Run("lookup failure is not a rejection", func(t *testing.T) {
		boom := errors.New("pg down")
		r := newRevokeRules(&fakeTargets{err: boom})
		_, err := r.Check(context.Background(), revokeReq(revokeUID, 3))
		if !errors.Is(err, boom) {
			t.Fatalf("err = %v, want the lookup error", err)
		}
		var rej *BusiRejection
		if errors.As(err, &rej) {
			t.Fatal("数据库故障被报成了业务拒绝")
		}
	})
}

func assertReject(t *testing.T, err error, want ingressv1.BusiCode) {
	t.Helper()
	var rej *BusiRejection
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v, want BusiRejection", err)
	}
	if rej.Code != want {
		t.Fatalf("code = %v, want %v", rej.Code, want)
	}
}

// ---- Service.Revoke ----

func newRevokeService(d *fakeDeliverer, p RevokePolicy) *Service {
	return NewService(ServiceConfig{
		Deliverer:    d,
		RevokePolicy: p,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestRevokeDeliversServerBuiltBody(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 9}}
	now := time.Now().UnixMilli()
	s := newRevokeService(d, newRevokeRules(&fakeTargets{rows: map[int64]seqmsg.Message{
		3: target(3, revokeUID, "", now-1000),
	}}))

	resp, err := s.Revoke(context.Background(), revokeReq(revokeUID, 3))
	if err != nil {
		t.Fatalf("revoke: %v", err)
	}
	ok, isOK := resp.GetResult().(*ingressv1.RevokeResponse_Ok)
	if !isOK || ok.Ok.GetSeq() != 9 {
		t.Fatalf("result = %+v", resp.GetResult())
	}

	if len(d.calls) != 1 {
		t.Fatalf("calls = %d, want 1", len(d.calls))
	}
	m := d.calls[0]
	if m.Kind != deliver.KindRevoke {
		t.Fatalf("kind = %q, want %q", m.Kind, deliver.KindRevoke)
	}
	if m.Conv != revokeConv || m.Sender != "1001" || m.Cmid != "r1" {
		t.Fatalf("outbound = %+v", m)
	}
	var body msgv1.Revoke
	if err := proto.Unmarshal(m.Body, &body); err != nil {
		t.Fatalf("body 不是 Revoke: %v", err)
	}
	// target_sender 必须由服务端填:客户端自报的话,一条群消息可以被
	// 伪造成「A 撤回了 B 的消息」。
	if body.GetTargetSeq() != 3 || body.GetTargetSender() != revokeUID {
		t.Fatalf("revoke body = %+v", &body)
	}
	// 本人撤回带 SELF。客户端靠 mode 选文案,不靠「sender 是不是群成员」猜。
	if body.GetMode() != msgv1.RevokeMode_REVOKE_MODE_SELF {
		t.Fatalf("mode = %v, want SELF", body.GetMode())
	}
}

func TestRevokeRejectionDoesNotDeliver(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 9}}
	// 存在但不是你的 —— 「不存在」走的是另一条路(可重试),见下一个用例。
	other := target(3, 2002, "", time.Now().UnixMilli()-1000)
	s := newRevokeService(d, newRevokeRules(&fakeTargets{rows: map[int64]seqmsg.Message{3: other}}))

	resp, err := s.Revoke(context.Background(), revokeReq(revokeUID, 3))
	if err != nil {
		t.Fatalf("业务拒绝必须是正常返回,不是 gRPC error: %v", err)
	}
	e, isErr := resp.GetResult().(*ingressv1.RevokeResponse_Error)
	if !isErr {
		t.Fatalf("result = %T, want Error", resp.GetResult())
	}
	if e.Error.GetCode() != ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED {
		t.Fatalf("code = %v", e.Error.GetCode())
	}
	if len(d.calls) != 0 {
		t.Fatalf("被拒的撤回仍然投递了: %+v", d.calls)
	}
}

// 「目标还没落库」是故障而不是拒绝:报成拒绝的话,用户点完发送立刻撤回
// 会随机失败,而那是这个功能最主要的用法。
func TestRevokeNotStoredIsRetryable(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 9}}
	tg := &fakeTargets{rows: map[int64]seqmsg.Message{}, missing: 100}
	s := newRevokeService(d, newRevokeRules(tg))

	_, err := s.Revoke(context.Background(), revokeReq(revokeUID, 3))
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("code = %v, want Unavailable(err=%v)", status.Code(err), err)
	}
	if len(d.calls) != 0 {
		t.Fatalf("delivered: %+v", d.calls)
	}
}

func TestRevokeValidatesFields(t *testing.T) {
	s := newRevokeService(&fakeDeliverer{}, nil)
	cases := map[string]*ingressv1.RevokeRequest{
		"no uid":        {Conv: "c1", Cmid: "r1", TargetSeq: 1},
		"no conv":       {Uid: 1, Cmid: "r1", TargetSeq: 1},
		"no cmid":       {Uid: 1, Conv: "c1", TargetSeq: 1},
		"no target seq": {Uid: 1, Conv: "c1", Cmid: "r1"},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := s.Revoke(context.Background(), req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %v, want InvalidArgument", status.Code(err))
			}
		})
	}
}

// 关掉校验(本地联调)时没有归属保证,但仍要能撤回:正文按客户端给的
// target_seq 构造,target_sender 留 0(客户端渲染匿名占位)。
func TestRevokeWithoutPolicy(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 4}}
	s := newRevokeService(d, nil)

	if _, err := s.Revoke(context.Background(), revokeReq(revokeUID, 7)); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	var body msgv1.Revoke
	if err := proto.Unmarshal(d.calls[0].Body, &body); err != nil {
		t.Fatalf("body: %v", err)
	}
	if body.GetTargetSeq() != 7 || body.GetTargetSender() != 0 {
		t.Fatalf("body = %+v", &body)
	}
}
