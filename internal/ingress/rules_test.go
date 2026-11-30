package ingress

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/plsenp/linkx/internal/conv"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

// fakeStatus 记录被调用的次数:有几条规则的价值恰恰在于「不该查库」。
type fakeStatus struct {
	view    conv.MemberView
	viewErr error
	banned  bool
	banErr  error

	viewCalls  int
	banCalls   int
	mergedCalls int
}

func (f *fakeStatus) LoadMemberView(context.Context, string, int64) (conv.MemberView, error) {
	f.viewCalls++
	return f.view, f.viewErr
}

func (f *fakeStatus) Banned(context.Context, int64, int64) (bool, error) {
	f.banCalls++
	return f.banned, f.banErr
}

// LoadMemberViewWithBan 是群聊路径的合并查询。banErr 优先于 viewErr:
// 封禁判定是合并 SQL 的一部分,查询失败就是整条失败。
func (f *fakeStatus) LoadMemberViewWithBan(context.Context, string, int64, int64) (conv.MemberView, bool, error) {
	f.mergedCalls++
	if f.banErr != nil {
		return conv.MemberView{}, false, f.banErr
	}
	if f.viewErr != nil {
		return conv.MemberView{}, false, f.viewErr
	}
	return f.view, f.banned, nil
}

func fixedNow(t time.Time) func() time.Time { return func() time.Time { return t } }

// valReq 与 service_test.go 的 req() 区分:那个是固定请求,这个是参数化用例。
//
// 返回 Envelope 而不是 SendRequest:校验器看到的就是这个,不依赖 RPC 类型。
func valReq(uid int64, convID string) Envelope {
	return Envelope{UID: uid, Conv: convID, Cmid: "c1"}
}

// wantReject 断言 err 是业务拒绝且码正确。业务拒绝必须是 BusiRejection ——
// 不是任意 error,否则 Service 会把它当可重试故障转成 Unavailable。
func wantReject(t *testing.T, err error, want ingressv1.BusiCode) {
	t.Helper()
	var rej *BusiRejection
	if !errors.As(err, &rej) {
		t.Fatalf("err = %v (%T), want *BusiRejection", err, err)
	}
	if rej.Code != want {
		t.Fatalf("code = %v, want %v (msg %q)", rej.Code, want, rej.Msg)
	}
}

func TestRulesGroup(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	nowMS := now.UnixMilli()

	cases := []struct {
		name    string
		view    conv.MemberView
		viewErr error
		want    ingressv1.BusiCode // 0 表示期望通过
	}{
		{
			name: "active member passes",
			view: conv.MemberView{ConvState: conv.ConvNormal, MemberState: conv.MemberActive},
		},
		{
			name: "mute expired passes",
			view: conv.MemberView{ConvState: conv.ConvNormal, MemberState: conv.MemberActive, MutedUntil: nowMS - 1},
		},
		{
			name: "mute with no expiry is still a mute",
			view: conv.MemberView{ConvState: conv.ConvNormal, MemberState: conv.MemberActive, MutedUntil: nowMS + 60_000},
			want: ingressv1.BusiCode_BUSI_CODE_MUTED,
		},
		{
			name: "mute boundary: until == now passes",
			// 语义是「禁言到 until 为止」,到点即解除,所以等于时放行。
			view: conv.MemberView{ConvState: conv.ConvNormal, MemberState: conv.MemberActive, MutedUntil: nowMS},
		},
		{
			name:    "conv missing",
			viewErr: conv.ErrConvNotFound,
			want:    ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND,
		},
		{
			name: "conv dissolved",
			view: conv.MemberView{ConvState: conv.ConvDissolved, MemberState: conv.MemberActive},
			want: ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND,
		},
		{
			name: "never a member",
			view: conv.MemberView{ConvState: conv.ConvNormal, MemberState: 0},
			want: ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP,
		},
		{
			name: "left",
			view: conv.MemberView{ConvState: conv.ConvNormal, MemberState: conv.MemberLeft},
			want: ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP,
		},
		{
			name: "kicked",
			view: conv.MemberView{ConvState: conv.ConvNormal, MemberState: conv.MemberKicked},
			want: ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP,
		},
		{
			// 解散的群 + 已退群的成员:必须先报 CONV_NOT_FOUND,
			// 否则会告诉客户端「你退群了」,而真实原因是群没了。
			name: "dissolved takes precedence over membership",
			view: conv.MemberView{ConvState: conv.ConvDissolved, MemberState: conv.MemberLeft},
			want: ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &fakeStatus{view: tc.view, viewErr: tc.viewErr}
			r := NewRules(RulesConfig{Status: st, Now: fixedNow(now)})

			err := r.Validate(context.Background(), valReq(1001, "g:42"), nil)
			if tc.want == 0 {
				if err != nil {
					t.Fatalf("unexpected rejection: %v", err)
				}
				return
			}
			wantReject(t, err, tc.want)
		})
	}
}

func TestRulesPair(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)

	cases := []struct {
		name string
		conv string
		uid  int64
		want ingressv1.BusiCode
	}{
		{"lower uid passes", "p:1001:2002", 1001, 0},
		{"higher uid passes", "p:1001:2002", 2002, 0},
		// 客户端历史上可能写成 p:<自己>:<对方>,不要求升序。
		{"descending order passes", "p:2002:1001", 1001, 0},
		{"outsider rejected", "p:1001:2002", 3003, ingressv1.BusiCode_BUSI_CODE_NOT_IN_GROUP},
		// 自己跟自己的会话不是单聊,按群处理 → 查不到 → CONV_NOT_FOUND。
		{"self pair falls through to group", "p:1001:1001", 1001, ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND},
		// 三段不是合法单聊 id,同样按群处理。
		{"malformed falls through to group", "p:1001:2002:3003", 1001, ingressv1.BusiCode_BUSI_CODE_CONV_NOT_FOUND},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			st := &fakeStatus{viewErr: conv.ErrConvNotFound}
			r := NewRules(RulesConfig{Status: st, Now: fixedNow(now)})

			err := r.Validate(context.Background(), valReq(tc.uid, tc.conv), nil)
			if tc.want == 0 {
				if err != nil {
					t.Fatalf("unexpected rejection: %v", err)
				}
				// 合法单聊不能查库:它是最高频路径,多一次往返没有意义。
				if st.viewCalls != 0 {
					t.Fatalf("LoadMemberView called %d times for a pair conv, want 0", st.viewCalls)
				}
				return
			}
			wantReject(t, err, tc.want)
		})
	}
}

func TestRulesBan(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)

	t.Run("ban wins over member checks", func(t *testing.T) {
		// 合并查询后封禁与成员状态一次拿到,但判定顺序不能变:封禁必须
		// 优先于「不在群」—— 否则被封禁的人会看到一条误导性的拒绝码。
		st := &fakeStatus{banned: true, view: conv.MemberView{
			ConvState: conv.ConvNormal, MemberState: 0, // 0 = 没有成员记录(哨兵)
		}}
		r := NewRules(RulesConfig{Status: st, Now: fixedNow(now)})

		wantReject(t, r.Validate(context.Background(), valReq(1001, "g:42"), nil),
			ingressv1.BusiCode_BUSI_CODE_BLOCKED)
		if st.mergedCalls != 1 {
			t.Fatalf("merged query calls = %d, want 1(群消息校验只许一次往返)", st.mergedCalls)
		}
	})

	t.Run("ban applies to pair convs too", func(t *testing.T) {
		st := &fakeStatus{banned: true}
		r := NewRules(RulesConfig{Status: st, Now: fixedNow(now)})

		wantReject(t, r.Validate(context.Background(), valReq(1001, "p:1001:2002"), nil),
			ingressv1.BusiCode_BUSI_CODE_BLOCKED)
	})
}

// 状态查询失败必须是可重试故障,不能被包装成业务拒绝。
// 这是本轮最重要的一条:数据库抖一下就把用户的消息判为「不在群里」,
// 客户端会把它当成终态,消息就真的丢了。
func TestRulesStatusFailureIsRetryable(t *testing.T) {
	now := time.UnixMilli(1_700_000_000_000)
	boom := errors.New("pg: connection reset")

	t.Run("ban check failure", func(t *testing.T) {
		// 单聊路径仍是独立的封禁查询;群聊路径由合并查询覆盖(下一个子测试)。
		st := &fakeStatus{banErr: boom}
		r := NewRules(RulesConfig{Status: st, Now: fixedNow(now)})

		err := r.Validate(context.Background(), valReq(1001, "p:1001:2002"), nil)
		if err == nil {
			t.Fatal("want error")
		}
		var rej *BusiRejection
		if errors.As(err, &rej) {
			t.Fatalf("db failure became a business rejection (%v); it must stay retryable", rej.Code)
		}
		if !errors.Is(err, boom) {
			t.Fatalf("err = %v, want it to wrap %v", err, boom)
		}
	})

	t.Run("merged group query failure", func(t *testing.T) {
		st := &fakeStatus{viewErr: boom}
		r := NewRules(RulesConfig{Status: st, Now: fixedNow(now)})

		err := r.Validate(context.Background(), valReq(1001, "g:42"), nil)
		var rej *BusiRejection
		if errors.As(err, &rej) {
			t.Fatalf("db failure became a business rejection (%v)", rej.Code)
		}
		if !errors.Is(err, boom) {
			t.Fatalf("err = %v, want it to wrap %v", err, boom)
		}
	})
}

func TestParsePair(t *testing.T) {
	cases := []struct {
		in   string
		a, b int64
		ok   bool
	}{
		{"p:1001:2002", 1001, 2002, true},
		{"p:2002:1001", 2002, 1001, true},
		{"p:1:2", 1, 2, true},
		{"p:0:2", 0, 0, false},
		{"p:1:1", 0, 0, false},
		{"p:-1:2", 0, 0, false},
		{"p:1", 0, 0, false},
		{"p:1:2:3", 0, 0, false},
		{"p::2", 0, 0, false},
		{"g:1:2", 0, 0, false},
		{"", 0, 0, false},
	}
	for _, tc := range cases {
		a, b, ok := conv.ParsePair(tc.in)
		if ok != tc.ok || a != tc.a || b != tc.b {
			t.Errorf("ParsePair(%q) = (%d, %d, %v), want (%d, %d, %v)",
				tc.in, a, b, ok, tc.a, tc.b, tc.ok)
		}
	}
}

func TestPairConvIDIsStable(t *testing.T) {
	// 两端用同一个函数生成才不会出现两个不同的 id。
	if got, want := conv.PairConvID(2002, 1001), "p:1001:2002"; got != want {
		t.Fatalf("PairConvID(2002, 1001) = %q, want %q", got, want)
	}
	if conv.PairConvID(1001, 2002) != conv.PairConvID(2002, 1001) {
		t.Fatal("PairConvID must be symmetric in its arguments")
	}
}
