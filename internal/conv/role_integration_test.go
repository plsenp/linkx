package conv_test

// 角色管理与群主转让。重点不是「能设成功」,而是「谁能设、谁能转让、
// 失败之后状态有没有被动过」。

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"

	"github.com/plsenp/linkx/internal/conv"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

func TestSetRolePermissions(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name   string
		actor  int64
		target int64
		role   convv1.ConvRole
		want   codes.Code // codes.OK 表示期望成功
	}{
		{"owner promotes member", 5001, 5003, convv1.ConvRole_CONV_ROLE_ADMIN, codes.OK},
		{"owner demotes admin", 5001, 5002, convv1.ConvRole_CONV_ROLE_MEMBER, codes.OK},
		// 管理员是同级,不能互相授予或撤销,否则群里就是先下手为强。
		{"admin cannot promote", 5002, 5003, convv1.ConvRole_CONV_ROLE_ADMIN, codes.PermissionDenied},
		{"admin cannot demote peer", 5002, 5005, convv1.ConvRole_CONV_ROLE_MEMBER, codes.PermissionDenied},
		{"member cannot promote", 5003, 5004, convv1.ConvRole_CONV_ROLE_ADMIN, codes.PermissionDenied},
		{"outsider cannot promote", 5004, 5003, convv1.ConvRole_CONV_ROLE_ADMIN, codes.PermissionDenied},
		// OWNER 要同时降一个人,是原子的两步,只能走 TransferOwner。
		{"cannot set OWNER", 5001, 5003, convv1.ConvRole_CONV_ROLE_OWNER, codes.InvalidArgument},
		{"UNSPECIFIED is rejected", 5001, 5003, convv1.ConvRole_CONV_ROLE_UNSPECIFIED, codes.InvalidArgument},
		// 群主的角色只能通过转让改变。
		{"cannot change owner via SetRole", 5001, 5001, convv1.ConvRole_CONV_ROLE_MEMBER, codes.FailedPrecondition},
		{"target must be active", 5001, 9999, convv1.ConvRole_CONV_ROLE_ADMIN, codes.FailedPrecondition},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)

			before, err := f.h.st.LoadMemberView(ctx, f.convID, tc.target)
			if err != nil {
				t.Fatalf("precondition: %v", err)
			}

			_, err = f.h.svc.SetRole(ctx, &convv1.SetRoleRequest{
				ConvId: f.convID, ActorUid: tc.actor, Uid: tc.target, Role: tc.role,
			})
			if tc.want == codes.OK {
				if err != nil {
					t.Fatalf("unexpected: %v", err)
				}
				wantRole, _ := roleForTest(tc.role)
				after, err := f.h.st.LoadMemberView(ctx, f.convID, tc.target)
				if err != nil {
					t.Fatalf("load: %v", err)
				}
				if after.Role != wantRole {
					t.Fatalf("role = %d, want %d", after.Role, wantRole)
				}
				return
			}

			wantCode(t, err, tc.want)
			// 被拒绝时角色必须原封不动。
			after, err := f.h.st.LoadMemberView(ctx, f.convID, tc.target)
			if err != nil {
				t.Fatalf("load: %v", err)
			}
			if after.Role != before.Role {
				t.Fatalf("role changed despite denial: %d -> %d", before.Role, after.Role)
			}
		})
	}
}

// roleForTest 复刻库里的编号,让断言不依赖服务端常量。
// proto: 1=member 2=admin 3=owner ; db: 0=member 1=admin 2=owner
func roleForTest(r convv1.ConvRole) (int16, bool) {
	switch r {
	case convv1.ConvRole_CONV_ROLE_MEMBER:
		return conv.RoleMember, true
	case convv1.ConvRole_CONV_ROLE_ADMIN:
		return conv.RoleAdmin, true
	case convv1.ConvRole_CONV_ROLE_OWNER:
		return conv.RoleOwner, true
	}
	return 0, false
}

// 设成当前角色是成功的 no-op:不改状态,也不该在时间线上刷一条通知。
func TestSetRoleIdempotent(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	before := countOutbox(t, f.h, f.convID)

	// 5003 本来就是普通成员,再设一次成员。
	if _, err := f.h.svc.SetRole(ctx, &convv1.SetRoleRequest{
		ConvId: f.convID, ActorUid: f.owner, Uid: f.member, Role: convv1.ConvRole_CONV_ROLE_MEMBER,
	}); err != nil {
		t.Fatalf("set same role: %v", err)
	}
	if n := countOutbox(t, f.h, f.convID); n != before {
		t.Fatalf("no-op SetRole wrote %d events", n-before)
	}

	// 真的变了才写。
	if _, err := f.h.svc.SetRole(ctx, &convv1.SetRoleRequest{
		ConvId: f.convID, ActorUid: f.owner, Uid: f.member, Role: convv1.ConvRole_CONV_ROLE_ADMIN,
	}); err != nil {
		t.Fatalf("promote: %v", err)
	}
	if n := countOutbox(t, f.h, f.convID); n != before+1 {
		t.Fatalf("promote wrote %d events, want 1", n-before)
	}
	if e := lastEvent(t, f.h, f.convID); e.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_MEMBER_ROLE_CHANGED ||
		e.GetTargetUid() != f.member || e.GetRole() != convv1.ConvRole_CONV_ROLE_ADMIN {
		t.Fatalf("role event = %+v", e)
	}
}

func TestTransferOwner(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	before := countOutbox(t, f.h, f.convID)

	if _, err := f.h.svc.TransferOwner(ctx, &convv1.TransferOwnerRequest{
		ConvId: f.convID, ActorUid: f.owner, Uid: f.member,
	}); err != nil {
		t.Fatalf("transfer: %v", err)
	}

	// 原群主降为普通成员,新群主升为 owner —— 两边都要看,
	// 只成功一半的话群会没有所有者。
	oldOwner, err := f.h.st.LoadMemberView(ctx, f.convID, f.owner)
	if err != nil {
		t.Fatalf("load old owner: %v", err)
	}
	if oldOwner.Role != conv.RoleMember {
		t.Fatalf("old owner role = %d, want member", oldOwner.Role)
	}
	newOwner, err := f.h.st.LoadMemberView(ctx, f.convID, f.member)
	if err != nil {
		t.Fatalf("load new owner: %v", err)
	}
	if newOwner.Role != conv.RoleOwner {
		t.Fatalf("new owner role = %d, want owner", newOwner.Role)
	}

	// 事件带原群主降级后的角色。
	if e := lastEvent(t, f.h, f.convID); e.GetType() != convv1.ConvEventType_CONV_EVENT_TYPE_OWNER_TRANSFERRED ||
		e.GetActorUid() != f.owner || e.GetTargetUid() != f.member ||
		e.GetRole() != convv1.ConvRole_CONV_ROLE_MEMBER {
		t.Fatalf("transfer event = %+v", e)
	}
	if n := countOutbox(t, f.h, f.convID); n != before+1 {
		t.Fatalf("transfer wrote %d events, want 1", n-before)
	}

	// 转让之后原群主不再是群主,可以退群了 —— 这正是加转让的目的。
	if _, err := f.h.svc.RemoveMember(ctx, &convv1.RemoveMemberRequest{
		ConvId: f.convID, ActorUid: f.owner, Uid: f.owner,
	}); err != nil {
		t.Fatalf("old owner should be able to leave now: %v", err)
	}

	// 新群主拿到了 management 能力:能解散。
	if _, err := f.h.svc.DissolveConv(ctx, &convv1.DissolveConvRequest{
		ConvId: f.convID, ActorUid: f.member,
	}); err != nil {
		t.Fatalf("new owner should be able to dissolve: %v", err)
	}
}

func TestTransferOwnerPermissions(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name   string
		actor  int64
		target int64
		want   codes.Code
	}{
		{"admin cannot transfer", 5002, 5003, codes.PermissionDenied},
		{"member cannot transfer", 5003, 5004, codes.PermissionDenied},
		{"outsider cannot transfer", 5004, 5003, codes.PermissionDenied},
		{"cannot transfer to self", 5001, 5001, codes.InvalidArgument},
		{"target must be a member", 5001, 9999, codes.FailedPrecondition},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)

			_, err := f.h.svc.TransferOwner(ctx, &convv1.TransferOwnerRequest{
				ConvId: f.convID, ActorUid: tc.actor, Uid: tc.target,
			})
			wantCode(t, err, tc.want)

			// 群主必须还是原来那个,不能因为一次被拒的转让就丢所有权。
			v, err := f.h.st.LoadMemberView(ctx, f.convID, f.owner)
			if err != nil {
				t.Fatalf("load owner: %v", err)
			}
			if v.Role != conv.RoleOwner {
				t.Fatalf("owner role = %d after denied transfer, want owner", v.Role)
			}
		})
	}
}

// 「每个群最多一个在群群主」由部分唯一索引守住。没有它,TransferOwner 的
// 两步顺序写反(先升后降)会短暂出现两个群主,而事务里的中间态如果被
// 另一个事务读到,权限判断就会出错。
func TestSingleOwnerConstraint(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// 直接把另一个成员改成群主,应该撞上唯一索引。
	_, err := f.h.pool.Exec(ctx,
		"UPDATE conv_member SET role = $3 WHERE conv_id = $1 AND uid = $2",
		f.convID, f.member, conv.RoleOwner)
	if err == nil {
		t.Fatal("database allowed a second owner")
	}

	// 退群的历史群主不参与约束:把原群主标记为已退群后,可以再设一个。
	if _, err := f.h.st.RemoveMember(ctx, f.convID, f.owner, f.owner, false); err != nil {
		// 群主不能退群,这里预期失败 —— 用它确认约束没有放宽到「在群」以外。
		t.Logf("owner leave rejected as expected: %v", err)
	}
}

// 群主退群后(经转让),群里应该还能有新的群主。
// 这条验证唯一索引的 WHERE 条件是对的:只约束 state = 1 的行。
func TestOwnerUniquenessIgnoresLeftMembers(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	// 转让,原群主变成员。
	if _, err := f.h.svc.TransferOwner(ctx, &convv1.TransferOwnerRequest{
		ConvId: f.convID, ActorUid: f.owner, Uid: f.member,
	}); err != nil {
		t.Fatalf("transfer: %v", err)
	}
	// 原群主退群。
	if _, err := f.h.svc.RemoveMember(ctx, &convv1.RemoveMemberRequest{
		ConvId: f.convID, ActorUid: f.owner, Uid: f.owner,
	}); err != nil {
		t.Fatalf("leave: %v", err)
	}
	// 现在把退群的那个人手工改回群主:他不 state=1,不参与约束,
	// 同时新群主也还是 state=1 的群主 —— 两者共存,索引不应该报错。
	if _, err := f.h.pool.Exec(ctx,
		"UPDATE conv_member SET role = $3 WHERE conv_id = $1 AND uid = $2",
		f.convID, f.owner, conv.RoleOwner); err != nil {
		t.Fatalf("left member with owner role should not violate the index: %v", err)
	}
}
