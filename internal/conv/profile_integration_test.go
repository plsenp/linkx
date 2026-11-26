package conv_test

// 群资料(名称/头像/公告)与成员列表的集成测试。
//
// 这组必须用真 PG:权限要读真实成员状态、资料要真的落库、member_count 是
// SQL 里的聚合。用 fake 验它们等于在测自己写的 if。没有 PG_TEST_DSN 时 skip。

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// 建群时传的名字必须落库,空串也是合法值(老调用方不带名字)。
func TestCreateConvStoresName(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	if _, err := h.svc.CreateConv(ctx, &convv1.CreateConvRequest{
		ConvId: "g:named", OwnerUid: 6001, Name: "研发一组",
	}); err != nil {
		t.Fatalf("create: %v", err)
	}
	info, err := h.st.ConvInfo(ctx, "g:named")
	if err != nil {
		t.Fatalf("load info: %v", err)
	}
	if info.Name != "研发一组" {
		t.Fatalf("name = %q, want 研发一组", info.Name)
	}
	if info.OwnerUID != 6001 || info.MemberCount != 1 {
		t.Fatalf("info = %+v, want owner=6001 members=1", info)
	}

	// 空名字:老调用方建群只给 conv_id 和 owner。
	if _, err := h.svc.CreateConv(ctx, &convv1.CreateConvRequest{
		ConvId: "g:noname", OwnerUid: 6002,
	}); err != nil {
		t.Fatalf("create without name: %v", err)
	}
	info, err = h.st.ConvInfo(ctx, "g:noname")
	if err != nil {
		t.Fatalf("load info: %v", err)
	}
	if info.Name != "" {
		t.Fatalf("name = %q, want empty", info.Name)
	}
}

// 改群资料:群主和管理员可以,普通成员和外人不行;被拒绝时资料不能变。
func TestUpdateConvInfoPermission(t *testing.T) {
	ctx := context.Background()

	cases := []struct {
		name  string
		actor int64
		want  codes.Code
	}{
		{"owner can rename", 5001, codes.OK},
		{"admin can rename", 5002, codes.OK},
		{"member cannot", 5003, codes.PermissionDenied},
		{"outsider cannot", 5999, codes.PermissionDenied},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			newName := "改过的名字"
			_, err := f.h.svc.UpdateConvInfo(ctx, &convv1.UpdateConvInfoRequest{
				ConvId: f.convID, ActorUid: tc.actor, Name: &newName,
			})
			info, loadErr := f.h.st.ConvInfo(ctx, f.convID)
			if loadErr != nil {
				t.Fatalf("load info: %v", loadErr)
			}
			if tc.want == codes.OK {
				if err != nil {
					t.Fatalf("unexpected: %v", err)
				}
				if info.Name != newName {
					t.Fatalf("name = %q, want %q", info.Name, newName)
				}
				return
			}
			wantCode(t, err, tc.want)
			// 权限失败不能留下半截写入。
			if info.Name != "" {
				t.Fatalf("name = %q, want unchanged empty after denied update", info.Name)
			}
		})
	}
}

// 部分更新:只改传了的字段;空串表示清空,而不是「没传」。
func TestUpdateConvInfoPartial(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)

	if _, err := h.svc.CreateConv(ctx, &convv1.CreateConvRequest{
		ConvId: "g:partial", OwnerUid: 6101, Name: "原名",
	}); err != nil {
		t.Fatalf("create: %v", err)
	}

	avatar, ann := "https://cdn.example/a.png", "第一条公告"
	if _, err := h.svc.UpdateConvInfo(ctx, &convv1.UpdateConvInfoRequest{
		ConvId: "g:partial", ActorUid: 6101, Avatar: &avatar, Announcement: &ann,
	}); err != nil {
		t.Fatalf("set avatar+announcement: %v", err)
	}
	info, err := h.st.ConvInfo(ctx, "g:partial")
	if err != nil {
		t.Fatalf("load info: %v", err)
	}
	if info.Name != "原名" || info.Avatar != avatar || info.Announcement != ann {
		t.Fatalf("info = %+v after partial update", info)
	}

	// 空串清空公告:它和「没传」是两件事,name/avatar 必须留着。
	empty := ""
	if _, err := h.svc.UpdateConvInfo(ctx, &convv1.UpdateConvInfoRequest{
		ConvId: "g:partial", ActorUid: 6101, Announcement: &empty,
	}); err != nil {
		t.Fatalf("clear announcement: %v", err)
	}
	info, err = h.st.ConvInfo(ctx, "g:partial")
	if err != nil {
		t.Fatalf("load info: %v", err)
	}
	if info.Announcement != "" || info.Name != "原名" || info.Avatar != avatar {
		t.Fatalf("info = %+v after clearing announcement", info)
	}

	// 一个字段都不传:InvalidArgument,不做无意义的 UPDATE。
	_, err = h.svc.UpdateConvInfo(ctx, &convv1.UpdateConvInfoRequest{
		ConvId: "g:partial", ActorUid: 6101,
	})
	wantCode(t, err, codes.InvalidArgument)
}

// ListMembers 返回成员行 + 群资料,并且只允许在群成员调用。
func TestListMembers(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t) // owner / admin / admin2 / member / other,共 5 人在群

	// 先给群一个名字,验证 info 里的资料也跟着来。
	name := "权限测试群"
	if _, err := f.h.svc.UpdateConvInfo(ctx, &convv1.UpdateConvInfoRequest{
		ConvId: f.convID, ActorUid: f.owner, Name: &name,
	}); err != nil {
		t.Fatalf("rename: %v", err)
	}

	// 普通成员也能看成员列表(不在群的人不能)。
	resp, err := f.h.svc.ListMembers(ctx, &convv1.ListMembersRequest{
		ConvId: f.convID, ActorUid: f.member,
	})
	if err != nil {
		t.Fatalf("list members: %v", err)
	}
	if got := len(resp.GetMembers()); got != 5 {
		t.Fatalf("members = %d, want 5", got)
	}
	// 排序契约:群主第一行,两个管理员紧随其后。
	first := resp.GetMembers()[0]
	if first.GetUid() != f.owner || first.GetRole() != convv1.ConvRole_CONV_ROLE_OWNER {
		t.Fatalf("first member = %+v, want owner %d", first, f.owner)
	}
	if resp.GetMembers()[1].GetRole() != convv1.ConvRole_CONV_ROLE_ADMIN ||
		resp.GetMembers()[2].GetRole() != convv1.ConvRole_CONV_ROLE_ADMIN {
		t.Fatalf("role order = %v, want two admins after owner", resp.GetMembers()[:3])
	}

	info := resp.GetInfo()
	if info.GetConvId() != f.convID || info.GetName() != name {
		t.Fatalf("info = %+v, want conv=%s name=%q", info, f.convID, name)
	}
	if info.GetOwnerUid() != f.owner {
		t.Fatalf("owner_uid = %d, want %d", info.GetOwnerUid(), f.owner)
	}
	if info.GetMemberCount() != 5 {
		t.Fatalf("member_count = %d, want 5", info.GetMemberCount())
	}

	// 外人看不到成员列表。
	_, err = f.h.svc.ListMembers(ctx, &convv1.ListMembersRequest{
		ConvId: f.convID, ActorUid: 5999,
	})
	wantCode(t, err, codes.PermissionDenied)
}

// 踢人之后:默认列表少一个,成员数跟着降;include_left 把审计行带回来。
func TestListMembersIncludeLeft(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	if _, err := f.h.svc.RemoveMember(ctx, &convv1.RemoveMemberRequest{
		ConvId: f.convID, ActorUid: f.owner, Uid: f.member,
	}); err != nil {
		t.Fatalf("kick: %v", err)
	}

	resp, err := f.h.svc.ListMembers(ctx, &convv1.ListMembersRequest{
		ConvId: f.convID, ActorUid: f.owner,
	})
	if err != nil {
		t.Fatalf("list active: %v", err)
	}
	if got := len(resp.GetMembers()); got != 4 {
		t.Fatalf("active members = %d, want 4", got)
	}
	if got := resp.GetInfo().GetMemberCount(); got != 4 {
		t.Fatalf("member_count = %d, want 4(被踢的不算)", got)
	}

	resp, err = f.h.svc.ListMembers(ctx, &convv1.ListMembersRequest{
		ConvId: f.convID, ActorUid: f.owner, IncludeLeft: true,
	})
	if err != nil {
		t.Fatalf("list with left: %v", err)
	}
	if got := len(resp.GetMembers()); got != 5 {
		t.Fatalf("members with left = %d, want 5", got)
	}
	var kicked *convv1.ConvMember
	for _, m := range resp.GetMembers() {
		if m.GetUid() == f.member {
			kicked = m
		}
	}
	if kicked == nil {
		t.Fatalf("kicked member %d not in include_left result", f.member)
	}
	// state 3 = 被踢(见 conv_member.state 的 CHECK)。
	if kicked.GetState() != 3 {
		t.Fatalf("kicked state = %d, want 3", kicked.GetState())
	}
}

// 解散后资料和成员列表都不可改/不可看。
func TestConvProfileOnDissolved(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)

	if _, err := f.h.svc.DissolveConv(ctx, &convv1.DissolveConvRequest{
		ConvId: f.convID, ActorUid: f.owner,
	}); err != nil {
		t.Fatalf("dissolve: %v", err)
	}

	name := "解散后改名"
	_, err := f.h.svc.UpdateConvInfo(ctx, &convv1.UpdateConvInfoRequest{
		ConvId: f.convID, ActorUid: f.owner, Name: &name,
	})
	wantCode(t, err, codes.FailedPrecondition)

	_, err = f.h.svc.ListMembers(ctx, &convv1.ListMembersRequest{
		ConvId: f.convID, ActorUid: f.owner,
	})
	wantCode(t, err, codes.FailedPrecondition)
}
