package conv_test

// IN-03:群消息校验的合并查询。守的是「一次往返拿到成员视图与封禁状态,
// 且语义与原 Banned + LoadMemberView 两步版本一致」。

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/conv"
)

func TestLoadMemberViewWithBan(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	now := time.Now().UnixMilli()

	// 1. 在群成员且未封禁。
	v, banned, err := f.h.st.LoadMemberViewWithBan(ctx, f.convID, f.member, now)
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if banned {
		t.Fatal("member must not be banned")
	}
	if v.MemberState != conv.MemberActive || v.ConvState != conv.ConvNormal {
		t.Fatalf("view = %+v, want active member", v)
	}

	// 2. 非成员:返回零值视图而不是错误(与 LoadMemberView 的哨兵约定一致)。
	v, banned, err = f.h.st.LoadMemberViewWithBan(ctx, f.convID, 9999, now)
	if err != nil {
		t.Fatalf("load non-member: %v", err)
	}
	if banned || v.MemberState != 0 {
		t.Fatalf("non-member view = %+v banned=%v, want zero view", v, banned)
	}

	// 3. 封禁在合并查询里可见。
	if _, err := f.h.pool.Exec(ctx,
		`INSERT INTO user_ban (uid, until_ts, reason, created_ts) VALUES ($1, 0, 'test', $2)`,
		f.member, now); err != nil {
		t.Fatalf("insert ban: %v", err)
	}
	v, banned, err = f.h.st.LoadMemberViewWithBan(ctx, f.convID, f.member, now)
	if err != nil {
		t.Fatalf("load banned: %v", err)
	}
	if !banned {
		t.Fatal("banned member must be reported as banned")
	}
	// 封禁与成员状态同一条 SQL 返回:判定顺序由调用方保证(封禁优先)。
	if v.MemberState != conv.MemberActive {
		t.Fatalf("member state = %d, want active(封禁不影响成员视图)", v.MemberState)
	}

	// 4. 会话不存在:ErrConvNotFound,与 LoadMemberView 一致。
	if _, _, err := f.h.st.LoadMemberViewWithBan(ctx, "g:missing", f.member, now); !errors.Is(err, conv.ErrConvNotFound) {
		t.Fatalf("err = %v, want ErrConvNotFound", err)
	}
}
