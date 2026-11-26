// Package conv 管理会话状态:会话、成员、封禁。
//
// 它是这些状态的唯一写入方。校验(定义在 ingress/rules.go)只读这里,
// 不自己维护任何副本 —— 否则「谁能发消息」会有两个答案。
//
// 为什么状态不能靠消息流异步传播:退群通知要经过 raw → sequencer 才能
// 被下游看到,而同一时刻的普通消息也在同一条队列里。如果校验读的是
// 「已经被消息流消化过的状态」,退群后发出的消息会被判为合法。
// 所以状态的写入走这里的事务,通知消息另行投影到时间线。
package conv

import (
	"errors"
	"strconv"
	"strings"
	"time"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// 会话与成员的状态值,与 migrations/0003_conv.sql 的 CHECK 约束一一对应。
const (
	ConvNormal    int16 = 1
	ConvDissolved int16 = 2
)

const (
	MemberActive int16 = 1
	MemberLeft   int16 = 2
	MemberKicked int16 = 3

	// memberNone 是 MemberView 里的哨兵值:该用户在会话里没有任何记录。
	// 真实的 state 从 1 起,所以不会冲突。
	memberNone int16 = 0
)

const (
	RoleMember int16 = 0
	RoleAdmin  int16 = 1
	RoleOwner  int16 = 2
)

var (
	// ErrConvNotFound 表示会话不存在。LoadMemberView 用它区分
	// 「查过了,没有」和「查询失败」—— 前者是拒绝,后者是可重试故障。
	ErrConvNotFound = errors.New("conv: conversation not found")

	// ErrConvExists 表示建群时会话已存在。
	ErrConvExists = errors.New("conv: conversation already exists")

	// ErrConvGone 表示会话存在但已解散。与 ErrConvNotFound 分开,
	// 是为了让调用方能给出「群已解散」而不是「群不存在」。
	ErrConvGone = errors.New("conv: conversation is dissolved")

	// ErrNotActive 表示目标用户在会话里不在群(从没进过、退群或被踢)。
	ErrNotActive = errors.New("conv: user is not an active member")

	// ErrNotOwner 表示操作者不是群主。转让群主时会先尝试把操作者降为成员,
	// 改不动就说明他不是群主。
	ErrNotOwner = errors.New("conv: actor is not the owner")
)

// MemberView 是校验一次所需的全部状态,由一次查询取得。
type MemberView struct {
	ConvState   int16
	MemberState int16 // memberNone 表示该用户没有成员记录
	MutedUntil  int64 // 毫秒时间戳;0 表示未禁言
	Role        int16
}

// ConvInfo 是群的资料。只对群会话有意义:单聊不落 conv 表,没有资料。
//
// OwnerUID 来自 conv_member 里 role=2 的那一行,不是 conv 表 —— 群主只有
// role 这一份真相(conv 表没有 owner 列,见 migrations/0003_conv.sql)。
type ConvInfo struct {
	ConvID       string
	Name         string
	Avatar       string
	Announcement string
	OwnerUID     int64
	MemberCount  int32 // 当前在群人数,不含已退群/被踢
	CreatedTS    int64
}

// Member 是群成员列表的一行。State 与 conv_member.state 一致。
type Member struct {
	UID        int64
	Role       int16
	State      int16
	MutedUntil int64
	JoinedTS   int64
}

// Active 表示该用户在会话里处于「在群」状态。
func (v MemberView) Active() bool { return v.MemberState == MemberActive }

// HasRecord 表示该用户在会话里有过成员记录(在群、已退群或被踢)。
// 用它区分「从没进过这个群」和「进过但已经不在了」,两者的拒绝文案可以不同。
func (v MemberView) HasRecord() bool { return v.MemberState != memberNone }

// zeroTime 表示「不设截止时间」:禁言传它等于解禁,封禁传它等于永久。
// 两种语义共用同一个零值,因为数据库里的表示就是 0。
var zeroTime time.Time

func msTime(ms int64) time.Time { return time.UnixMilli(ms) }

// roleFromProto 把协议里的角色转成数据库值。
//
// 两边的编号不是一一对应:proto3 的零值必须是 UNSPECIFIED,所以那边从 1 起,
// 库里从 0 起。转换只在这一处做,别在调用点手写数字。
func roleFromProto(r convv1.ConvRole) (int16, bool) {
	switch r {
	case convv1.ConvRole_CONV_ROLE_MEMBER:
		return RoleMember, true
	case convv1.ConvRole_CONV_ROLE_ADMIN:
		return RoleAdmin, true
	case convv1.ConvRole_CONV_ROLE_OWNER:
		return RoleOwner, true
	default:
		return 0, false
	}
}

func roleToProto(r int16) convv1.ConvRole {
	switch r {
	case RoleMember:
		return convv1.ConvRole_CONV_ROLE_MEMBER
	case RoleAdmin:
		return convv1.ConvRole_CONV_ROLE_ADMIN
	case RoleOwner:
		return convv1.ConvRole_CONV_ROLE_OWNER
	default:
		return convv1.ConvRole_CONV_ROLE_UNSPECIFIED
	}
}

// PairPrefix 是单聊 conv_id 的前缀。
//
// 单聊不落库:类型由格式推导,发送者必须是这两方之一。伪造别人的单聊
// conv_id 只会让自己被拒,所以不需要额外查询就能判定。
//
// 群 id 不要用这个前缀,否则会被当单聊解析。
const PairPrefix = "p:"

// PairConvID 生成单聊的 conv_id:双方 uid 升序拼接。
// 两端用同一个函数生成,才不会出现 p:2:1 和 p:1:2 两个不同的会话。
func PairConvID(a, b int64) string {
	if a > b {
		a, b = b, a
	}
	return PairPrefix + strconv.FormatInt(a, 10) + ":" + strconv.FormatInt(b, 10)
}

// ParsePair 解析单聊 conv_id。ok=false 表示这不是一个合法的单聊 id,
// 调用方应当按群会话处理。
//
// 不要求升序:客户端历史上可能写成 p:<自己>:<对方>。但两段必须不同,
// 自己跟自己的会话不是单聊。
func ParsePair(convID string) (a, b int64, ok bool) {
	rest, found := strings.CutPrefix(convID, PairPrefix)
	if !found {
		return 0, 0, false
	}
	left, right, found := strings.Cut(rest, ":")
	if !found {
		return 0, 0, false
	}
	a, err := strconv.ParseInt(left, 10, 64)
	if err != nil || a <= 0 {
		return 0, 0, false
	}
	b, err = strconv.ParseInt(right, 10, 64)
	if err != nil || b <= 0 || a == b {
		return 0, 0, false
	}
	return a, b, true
}
