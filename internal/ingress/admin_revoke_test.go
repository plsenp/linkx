package ingress

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/deliver"
	"github.com/plsenp/linkx/internal/seqmsg"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

func newAdminRules(tg TargetLoader) *AdminRevokeRules {
	return NewAdminRevokeRules(AdminRevokeRulesConfig{
		Targets: tg,
		Window:  90 * 24 * time.Hour,
		Sleep:   func(context.Context, time.Duration) {},
	})
}

func adminReq(target int64) *ingressv1.AdminRevokeRequest {
	return &ingressv1.AdminRevokeRequest{
		Conv:        revokeConv,
		TargetSeq:   target,
		OperatorUid: 9001,
		Cmid:        "mod-1",
		Reason:      "abuse",
		CaseRef:     "case-7",
	}
}

func adminCtx() context.Context {
	return caller.NewContext(context.Background(), caller.Identity{Name: "admin", Admin: true})
}

// 与本人撤回最关键的区别:别人的消息也能撤。
func TestAdminRulesRemovesOthersMessage(t *testing.T) {
	now := time.Now().UnixMilli()
	r := newAdminRules(&fakeTargets{rows: map[int64]seqmsg.Message{
		3: target(3, 2002, "", now-1000),
	}})
	got, err := r.Check(adminCtx(), adminReq(3))
	if err != nil {
		t.Fatalf("unexpected: %v", err)
	}
	if got.Seq != 3 || got.Sender != 2002 {
		t.Fatalf("target = %+v", got)
	}
}

// 窗口是 90 天,不是 2 分钟 —— 被举报的消息不可能是两分钟内发的。
func TestAdminRulesWindowIsNinetyDays(t *testing.T) {
	now := time.Now().UnixMilli()
	day := int64(24 * 60 * 60 * 1000)

	old := target(3, 2002, "", now-30*day)
	r := newAdminRules(&fakeTargets{rows: map[int64]seqmsg.Message{3: old}})
	if _, err := r.Check(adminCtx(), adminReq(3)); err != nil {
		t.Fatalf("30 天前的消息应当能撤: %v", err)
	}

	// 超过热窗口就不行 —— 归档之后判定无从做起。
	ancient := target(3, 2002, "", now-120*day)
	r = newAdminRules(&fakeTargets{rows: map[int64]seqmsg.Message{3: ancient}})
	_, err := r.Check(adminCtx(), adminReq(3))
	assertReject(t, err, ingressv1.BusiCode_BUSI_CODE_REVOKE_EXPIRED)
}

// 事件与撤回记录都不能被「移除」:删掉一条撤回会让原文复活。
func TestAdminRulesOnlyUserMessages(t *testing.T) {
	now := time.Now().UnixMilli()
	for _, kind := range []string{deliver.KindConvEvent, deliver.KindRevoke} {
		r := newAdminRules(&fakeTargets{rows: map[int64]seqmsg.Message{
			3: target(3, 2002, kind, now-1000),
		}})
		_, err := r.Check(adminCtx(), adminReq(3))
		assertReject(t, err, ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED)
	}
}

// 后台的「查不到」按业务拒绝返回,不是本人撤回那种「你重试」:
// 90 天的窗口下查不到,几乎总是真的归档或不存在了。
func TestAdminRulesMissingIsNotFound(t *testing.T) {
	tg := &fakeTargets{rows: map[int64]seqmsg.Message{}, missing: 100}
	r := newAdminRules(tg)
	_, err := r.Check(adminCtx(), adminReq(3))
	assertReject(t, err, ingressv1.BusiCode_BUSI_CODE_REVOKE_NOT_FOUND)
	if tg.calls != 4 {
		t.Fatalf("calls = %d, want 4(先给它落库的时间)", tg.calls)
	}
}

// 一条刚发出来就被举报的消息,撤回请求可能跑在落库之前。
func TestAdminRulesWaitsForStore(t *testing.T) {
	now := time.Now().UnixMilli()
	r := newAdminRules(&fakeTargets{
		rows:    map[int64]seqmsg.Message{3: target(3, 2002, "", now-1000)},
		missing: 2,
	})
	if _, err := r.Check(adminCtx(), adminReq(3)); err != nil {
		t.Fatalf("第二次查询才落库,应当成功: %v", err)
	}
}

// ---- Service.AdminRevoke ----

func newAdminService(d *fakeDeliverer, p AdminRevokePolicy) *Service {
	return NewService(ServiceConfig{
		Deliverer:         d,
		AdminRevokePolicy: p,
		Logger:            slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestAdminRevokeDeliversModerationBody(t *testing.T) {
	d := &fakeDeliverer{res: deliver.Result{Seq: 31}}
	now := time.Now().UnixMilli()
	s := newAdminService(d, newAdminRules(&fakeTargets{rows: map[int64]seqmsg.Message{
		3: target(3, 2002, "", now-1000),
	}}))

	resp, err := s.AdminRevoke(adminCtx(), adminReq(3))
	if err != nil {
		t.Fatalf("admin revoke: %v", err)
	}
	ok, isOK := resp.GetResult().(*ingressv1.AdminRevokeResponse_Ok)
	if !isOK || ok.Ok.GetSeq() != 31 {
		t.Fatalf("result = %+v", resp.GetResult())
	}

	m := d.calls[0]
	if m.Kind != deliver.KindRevoke {
		t.Fatalf("kind = %q", m.Kind)
	}
	// 记录的 sender 是操作人,不是原发送者。客户端靠 mode 判断怎么渲染。
	if m.Sender != "9001" {
		t.Fatalf("sender = %q, want 操作人 9001", m.Sender)
	}
	var body msgv1.Revoke
	if err := proto.Unmarshal(m.Body, &body); err != nil {
		t.Fatalf("body: %v", err)
	}
	if body.GetTargetSeq() != 3 || body.GetTargetSender() != 2002 {
		t.Fatalf("body = %+v", &body)
	}
	if body.GetMode() != msgv1.RevokeMode_REVOKE_MODE_MODERATION {
		t.Fatalf("mode = %v, want MODERATION", body.GetMode())
	}
	if body.GetReason() != "abuse" || body.GetCaseRef() != "case-7" {
		t.Fatalf("审计字段丢了: %+v", &body)
	}
}

// 白名单配错(比如手滑给网关加了 "*")时,这一层仍然拦得住。
func TestAdminRevokeRequiresAdminIdentity(t *testing.T) {
	s := newAdminService(&fakeDeliverer{}, newAdminRules(&fakeTargets{}))

	nonAdmin := caller.NewContext(context.Background(), caller.Identity{Name: "gateway"})
	if _, err := s.AdminRevoke(nonAdmin, adminReq(3)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("code = %v, want PermissionDenied", status.Code(err))
	}
	// 完全没身份(本地关掉鉴权的部署)也不行。
	if _, err := s.AdminRevoke(context.Background(), adminReq(3)); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("无身份 code = %v, want PermissionDenied", status.Code(err))
	}
}

func TestAdminRevokeUnconfigured(t *testing.T) {
	d := &fakeDeliverer{}
	s := newAdminService(d, nil)
	_, err := s.AdminRevoke(adminCtx(), adminReq(3))
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("code = %v, want Unimplemented", status.Code(err))
	}
	if len(d.calls) != 0 {
		t.Fatal("未装配策略却投递了")
	}
}

func TestAdminRevokeValidatesFields(t *testing.T) {
	s := newAdminService(&fakeDeliverer{}, newAdminRules(&fakeTargets{}))
	cases := map[string]*ingressv1.AdminRevokeRequest{
		"no conv":     {TargetSeq: 1, OperatorUid: 1, Cmid: "c"},
		"no cmid":     {Conv: "g:1", TargetSeq: 1, OperatorUid: 1},
		"no operator": {Conv: "g:1", TargetSeq: 1, Cmid: "c"},
		"no target":   {Conv: "g:1", OperatorUid: 1, Cmid: "c"},
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := s.AdminRevoke(adminCtx(), req); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("code = %v, want InvalidArgument", status.Code(err))
			}
		})
	}
}

// 业务拒绝是正常返回,不是 gRPC error —— 与 Send/Revoke 同一套约定。
func TestAdminRevokeBusiErrorIsNotStatus(t *testing.T) {
	d := &fakeDeliverer{}
	// 目标存在但类型不对(会话事件)→ 拒绝。
	s := newAdminService(d, newAdminRules(&fakeTargets{
		rows: map[int64]seqmsg.Message{3: target(3, 2002, deliver.KindConvEvent, time.Now().UnixMilli()-1000)},
	}))
	resp, err := s.AdminRevoke(adminCtx(), adminReq(3))
	if err != nil {
		t.Fatalf("业务拒绝必须是正常返回: %v", err)
	}
	e, isErr := resp.GetResult().(*ingressv1.AdminRevokeResponse_Error)
	if !isErr {
		t.Fatalf("result = %T", resp.GetResult())
	}
	if e.Error.GetCode() != ingressv1.BusiCode_BUSI_CODE_REVOKE_DENIED {
		t.Fatalf("code = %v", e.Error.GetCode())
	}
	if len(d.calls) != 0 {
		t.Fatal("被拒的撤回仍然投递了")
	}
}
