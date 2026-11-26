package conv_test

// ConvService 的集成测试:权限判定跑在真实状态上。
//
// 权限逻辑放在 Service 而不是 Store,所以它必须能和 Store 一起验证 ——
// 单独用一个 fake 状态机测权限,测的是 fake 而不是生产代码。

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/conv"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if err == nil {
		t.Fatalf("want %v, got nil", want)
	}
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (%v), want %v", got, err, want)
	}
}

// setRole 直接改角色。AddMember 只加普通成员,测试要造管理员只能这样。
func setRole(t *testing.T, h harness, convID string, uid int64, role int16) {
	t.Helper()
	if _, err := h.pool.Exec(context.Background(),
		"UPDATE conv_member SET role = $3 WHERE conv_id = $1 AND uid = $2",
		convID, uid, role); err != nil {
		t.Fatalf("set role: %v", err)
	}
}

// fixture 造一个「群主 + 管理员 + 两个普通成员」的群。
type fixture struct {
	h      harness
	convID string
	owner  int64
	admin  int64
	admin2 int64 // 第二个管理员:验证「同级不能互相操作」需要两个
	member int64
	other  int64
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	h := newHarness(t)
	ctx := context.Background()

	f := &fixture{
		h: h, convID: "g:perm",
		owner: 5001, admin: 5002, admin2: 5005, member: 5003, other: 5004,
	}
	if err := h.st.CreateConv(ctx, f.convID, "", f.owner); err != nil {
		t.Fatalf("create conv: %v", err)
	}
	for _, uid := range []int64{f.admin, f.admin2, f.member, f.other} {
		if err := h.st.AddMember(ctx, f.convID, f.owner, uid); err != nil {
			t.Fatalf("add %d: %v", uid, err)
		}
	}
	setRole(t, h, f.convID, f.admin, conv.RoleAdmin)
	setRole(t, h, f.convID, f.admin2, conv.RoleAdmin)
	return f
}

func TestPermissionDissolve(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		actor int64
		want  codes.Code // codes.OK 表示期望成功
	}{
		{"owner can dissolve", 5001, codes.OK},
		{"admin cannot", 5002, codes.PermissionDenied},
		{"member cannot", 5003, codes.PermissionDenied},
		{"outsider cannot", 5004, codes.PermissionDenied},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			_, err := f.h.svc.DissolveConv(ctx, &convv1.DissolveConvRequest{
				ConvId: f.convID, ActorUid: tc.actor,
			})
			if tc.want == codes.OK {
				if err != nil {
					t.Fatalf("unexpected: %v", err)
				}
				return
			}
			wantCode(t, err, tc.want)
			// 权限失败不能把群解散掉。
			v, err := f.h.st.LoadMemberView(ctx, f.convID, f.owner)
			if err != nil || v.ConvState != conv.ConvNormal {
				t.Fatalf("conv state changed after denied dissolve: %+v err=%v", v, err)
			}
		})
	}
}

func TestPermissionAddMember(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		actor int64
		want  codes.Code
	}{
		{"owner can add", 5001, codes.OK},
		{"admin can add", 5002, codes.OK},
		{"member cannot", 5003, codes.PermissionDenied},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			newUID := int64(6001)
			_, err := f.h.svc.AddMember(ctx, &convv1.AddMemberRequest{
				ConvId: f.convID, ActorUid: tc.actor, Uid: newUID,
			})
			if tc.want == codes.OK {
				if err != nil {
					t.Fatalf("unexpected: %v", err)
				}
				v, err := f.h.st.LoadMemberView(ctx, f.convID, newUID)
				if err != nil || !v.Active() {
					t.Fatalf("member not added: %+v err=%v", v, err)
				}
				return
			}
			wantCode(t, err, tc.want)
			// 会话存在但成员不存在时 LoadMemberView 返回的是 member_state=0,
			// 不是 error —— 所以要看 HasRecord 而不是 err。
			v, err := f.h.st.LoadMemberView(ctx, f.convID, newUID)
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if v.HasRecord() {
				t.Fatal("member was added despite permission denial")
			}
		})
	}
}

func TestPermissionRemoveMember(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name   string
		actor  int64
		target int64
		want   codes.Code
	}{
		{"member leaves by self", 5003, 5003, codes.OK},
		// 群主退群会让群失去所有者,而转让群主还没实现。
		{"owner cannot leave", 5001, 5001, codes.FailedPrecondition},
		{"admin kicks member", 5002, 5003, codes.OK},
		{"owner kicks admin", 5001, 5002, codes.OK},
		{"member cannot kick", 5003, 5004, codes.PermissionDenied},
		{"admin cannot kick peer admin", 5002, 5005, codes.PermissionDenied},
		{"admin cannot kick owner", 5002, 5001, codes.PermissionDenied},
		{"outsider cannot kick", 5004, 5003, codes.PermissionDenied},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			_, err := f.h.svc.RemoveMember(ctx, &convv1.RemoveMemberRequest{
				ConvId: f.convID, ActorUid: tc.actor, Uid: tc.target,
			})
			if tc.want == codes.OK {
				if err != nil {
					t.Fatalf("unexpected: %v", err)
				}
				v, err := f.h.st.LoadMemberView(ctx, f.convID, tc.target)
				if err != nil || v.Active() {
					t.Fatalf("target still active: %+v err=%v", v, err)
				}
				return
			}
			wantCode(t, err, tc.want)
			v, err := f.h.st.LoadMemberView(ctx, f.convID, tc.target)
			if err != nil || !v.Active() {
				t.Fatalf("target was removed despite denial: %+v err=%v", v, err)
			}
		})
	}
}

func TestPermissionMute(t *testing.T) {
	ctx := context.Background()
	until := int64(1_800_000_000_000)

	cases := []struct {
		name   string
		actor  int64
		target int64
		want   codes.Code
	}{
		{"admin mutes member", 5002, 5003, codes.OK},
		{"owner mutes admin", 5001, 5002, codes.OK},
		{"member cannot mute", 5003, 5004, codes.PermissionDenied},
		{"admin cannot mute peer admin", 5002, 5005, codes.PermissionDenied},
		{"admin cannot mute owner", 5002, 5001, codes.PermissionDenied},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			_, err := f.h.svc.MuteMember(ctx, &convv1.MuteMemberRequest{
				ConvId: f.convID, ActorUid: tc.actor, Uid: tc.target, UntilMs: until,
			})
			if tc.want == codes.OK {
				if err != nil {
					t.Fatalf("unexpected: %v", err)
				}
				v, err := f.h.st.LoadMemberView(ctx, f.convID, tc.target)
				if err != nil || v.MutedUntil != until {
					t.Fatalf("not muted: %+v err=%v", v, err)
				}
				return
			}
			wantCode(t, err, tc.want)
			v, err := f.h.st.LoadMemberView(ctx, f.convID, tc.target)
			if err != nil || v.MutedUntil != 0 {
				t.Fatalf("muted despite denial: %+v err=%v", v, err)
			}
		})
	}
}

// 群 id 用 p: 前缀会被投递路径当成单聊,绕过全部成员校验。
// 这个必须在建群时挡住,不能等到发送时才发现。
func TestCreateConvRejectsPairPrefix(t *testing.T) {
	f := newFixture(t)
	_, err := f.h.svc.CreateConv(context.Background(), &convv1.CreateConvRequest{
		ConvId: conv.PairConvID(5001, 5002), OwnerUid: 5001,
	})
	wantCode(t, err, codes.InvalidArgument)
}

func TestCreateConvAlreadyExistsViaService(t *testing.T) {
	f := newFixture(t)
	_, err := f.h.svc.CreateConv(context.Background(), &convv1.CreateConvRequest{
		ConvId: f.convID, OwnerUid: 9999,
	})
	wantCode(t, err, codes.AlreadyExists)
}

func TestMuteAndUnmute(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// 禁言。
	if _, err := f.h.svc.MuteMember(ctx, &convv1.MuteMemberRequest{
		ConvId: f.convID, ActorUid: f.admin, Uid: f.member, UntilMs: 1_800_000_000_000,
	}); err != nil {
		t.Fatalf("mute: %v", err)
	}
	f.h.wantReject(t, f.member, f.convID, ingressv1.BusiCode_BUSI_CODE_MUTED)

	// until_ms = 0 是解禁,不需要单独的 Unmute RPC。
	if _, err := f.h.svc.MuteMember(ctx, &convv1.MuteMemberRequest{
		ConvId: f.convID, ActorUid: f.admin, Uid: f.member, UntilMs: 0,
	}); err != nil {
		t.Fatalf("unmute: %v", err)
	}
	f.h.wantPass(t, f.member, f.convID)
}
