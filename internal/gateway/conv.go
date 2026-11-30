package gateway

// 会话管理的两条命令:CMD_CONV_OP / CMD_CONV_OP_RESULT。
//
// 三个与 SEND 不同的共同点:
//
//   - **actor 由网关填**。ConvService 的每个请求都带 actor_uid,网关从连接
//     上取(uid 认证而来),客户端没有自报字段。ConvService 的 actor_uid
//     从此有两个来源:gRPC 直连(内部调用方 / 后台 / e2e)与网关(客户端,
//     网关填)—— 客户端伪造身份这条路被协议堵住。
//   - **失败不断连接**。这些操作不占 seq、不进消息流,失败不影响后续消息
//     的确认顺序(与 CMD_READ / CMD_REVOKE 一致,与 CMD_SEND 相反)。
//   - **结果不携带业务数据**。加人/踢人/解散的状态变化通过 conv_event 推送
//     到达所有人(包括操作者自己);建群没有事件(群刚建时只有 owner)。
//     客户端等待「自己的操作被受理」看帧头 Seq 关联的 Result,等待「群里
//     变了什么」看推送 —— 两条通道,别混。
//
// 权限判定全部在 ConvService(成员视图 + 角色比较),网关只做翻译。

import (
	"context"
	"errors"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/gwx"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// Convs 是网关对会话管理的窄依赖。只包含客户端协议透传的操作;
// MuteMember / SetRole 与协议里的预留编号一起,实现时再进这个接口。
// BanUser / UnbanUser 不进 —— 全局封禁是运营操作,入口在后台。
type Convs interface {
	CreateConv(ctx context.Context, req *convv1.CreateConvRequest) (*convv1.CreateConvResponse, error)
	AddMember(ctx context.Context, req *convv1.AddMemberRequest) (*convv1.AddMemberResponse, error)
	RemoveMember(ctx context.Context, req *convv1.RemoveMemberRequest) (*convv1.RemoveMemberResponse, error)
	DissolveConv(ctx context.Context, req *convv1.DissolveConvRequest) (*convv1.DissolveConvResponse, error)
	TransferOwner(ctx context.Context, req *convv1.TransferOwnerRequest) (*convv1.TransferOwnerResponse, error)
	UpdateConvInfo(ctx context.Context, req *convv1.UpdateConvInfoRequest) (*convv1.UpdateConvInfoResponse, error)
	ListMembers(ctx context.Context, req *convv1.ListMembersRequest) (*convv1.ListMembersResponse, error)
}

func (h *Handler) handleConvOp(c gwx.Conn, f *gwx.Frame) error {
	if h.convs == nil {
		h.replyError(c, f.Seq, CodeInternal, "conversation management is not available on this gateway")
		return nil
	}
	var req gatewayv1.ConvOpRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed conv op payload")
		return nil
	}

	// uid 从连接取。走到这里连接必然已认证(OnMessage 的分发前提),
	// 但显式取一次让下面的每个分支都能直接用。
	actor := c.UID()

	ctx, cancel := context.WithTimeout(h.ctx, h.convTmo)
	defer cancel()

	switch op := req.GetOp().(type) {
	case *gatewayv1.ConvOpRequest_Create:
		if op.Create.GetConv() == "" {
			h.replyError(c, f.Seq, CodeBadRequest, "conv is required")
			return nil
		}
		_, err := h.convs.CreateConv(ctx, &convv1.CreateConvRequest{
			ConvId:   op.Create.GetConv(),
			OwnerUid: actor,
			Name:     op.Create.GetName(),
		})
		h.finishConvOp(c, f, err, "create conv", op.Create.GetConv())
	case *gatewayv1.ConvOpRequest_Add:
		if err := checkMemberOp(op.Add.GetConv(), op.Add.GetUid()); err != nil {
			h.replyError(c, f.Seq, CodeBadRequest, err.Error())
			return nil
		}
		_, err := h.convs.AddMember(ctx, &convv1.AddMemberRequest{
			ConvId:   op.Add.GetConv(),
			ActorUid: actor,
			Uid:      op.Add.GetUid(),
		})
		h.finishConvOp(c, f, err, "add member", op.Add.GetConv())
	case *gatewayv1.ConvOpRequest_Remove:
		if err := checkMemberOp(op.Remove.GetConv(), op.Remove.GetUid()); err != nil {
			h.replyError(c, f.Seq, CodeBadRequest, err.Error())
			return nil
		}
		// uid == actor 是退群,否则是踢人。语义判定在 ConvService,
		// 网关不区分 —— 分了就会有两处权限逻辑。
		_, err := h.convs.RemoveMember(ctx, &convv1.RemoveMemberRequest{
			ConvId:   op.Remove.GetConv(),
			ActorUid: actor,
			Uid:      op.Remove.GetUid(),
		})
		h.finishConvOp(c, f, err, "remove member", op.Remove.GetConv())
	case *gatewayv1.ConvOpRequest_UpdateInfo:
		upd := op.UpdateInfo
		if upd.GetConv() == "" {
			h.replyError(c, f.Seq, CodeBadRequest, errConvRequired.Error())
			return nil
		}
		_, err := h.convs.UpdateConvInfo(ctx, &convv1.UpdateConvInfoRequest{
			ConvId:       upd.GetConv(),
			ActorUid:     actor,
			Name:         upd.Name,
			Avatar:       upd.Avatar,
			Announcement: upd.Announcement,
		})
		// 群资料不是消息(没有 seq),不会走 conv_event 广播 —— 客户端刷新
		// 靠下一次 ListDialogs,或操作者本地乐观更新。
		h.finishConvOp(c, f, err, "update conv info", upd.GetConv())
	case *gatewayv1.ConvOpRequest_TransferOwner:
		if err := checkMemberOp(op.TransferOwner.GetConv(), op.TransferOwner.GetUid()); err != nil {
			h.replyError(c, f.Seq, CodeBadRequest, err.Error())
			return nil
		}
		// 群主要走人只能解散或转让:转让成功后旧群主变普通成员,
		// 才允许走 CMD_CONV_OP remove 退群(判定在 ConvService)。
		_, err := h.convs.TransferOwner(ctx, &convv1.TransferOwnerRequest{
			ConvId:   op.TransferOwner.GetConv(),
			ActorUid: actor,
			Uid:      op.TransferOwner.GetUid(),
		})
		h.finishConvOp(c, f, err, "transfer owner", op.TransferOwner.GetConv())
	case *gatewayv1.ConvOpRequest_Dissolve:
		if op.Dissolve.GetConv() == "" {
			h.replyError(c, f.Seq, CodeBadRequest, "conv is required")
			return nil
		}
		_, err := h.convs.DissolveConv(ctx, &convv1.DissolveConvRequest{
			ConvId:   op.Dissolve.GetConv(),
			ActorUid: actor,
		})
		h.finishConvOp(c, f, err, "dissolve conv", op.Dissolve.GetConv())
	default:
		// proto3 的未知 oneof 分支不会到这里(解码时丢弃),这是「op 没填」。
		// 与「填了不认识的分支」不同,后者在服务端老版本上是静默忽略 ——
		// 两个都必须回错而不是空 Result,否则客户端会把失败当成功。
		h.replyError(c, f.Seq, CodeBadRequest, "conv op is required")
	}
	return nil
}

// finishConvOp 统一成功与失败两条出口:成功回 Result(空),失败回错误帧。
// 失败不断连接 —— 这些操作不占 seq,不影响后续消息的确认顺序。
func (h *Handler) finishConvOp(c gwx.Conn, f *gwx.Frame, err error, action, conv string) {
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, action+" failed", "conv", conv, "uid", c.UID())
		return
	}
	h.reply(c, f.Seq, CmdConvOpResult, &gatewayv1.ConvOpResult{})
}

// checkMemberOp 是 add / remove 共用的参数校验。
func checkMemberOp(conv string, uid int64) error {
	if conv == "" {
		return errConvRequired
	}
	if uid <= 0 {
		return errUIDRequired
	}
	return nil
}

var (
	errConvRequired = errors.New("conv is required")
	errUIDRequired  = errors.New("uid is required")
)

// handleConvMembers 是 CMD_CONV_MEMBERS:拉群成员列表。
//
// 这是读命令,与 CONV_OP 分开:CONV_OP 的响应统一只有成功/失败,把成员列表
// 塞进去会让"写操作"和"读查询"共享一条语义不一致的通道。
// 权限在 ConvService.ListMembers 里判(actor 必须在群),网关只翻译。
func (h *Handler) handleConvMembers(c gwx.Conn, f *gwx.Frame) error {
	if h.convs == nil {
		h.replyError(c, f.Seq, CodeInternal, "conversation management is not available on this gateway")
		return nil
	}
	var req gatewayv1.ConvMembersRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed conv members payload")
		return nil
	}
	if req.GetConv() == "" {
		h.replyError(c, f.Seq, CodeBadRequest, errConvRequired.Error())
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.convTmo)
	defer cancel()

	resp, err := h.convs.ListMembers(ctx, &convv1.ListMembersRequest{
		ConvId:      req.GetConv(),
		ActorUid:    c.UID(),
		IncludeLeft: req.GetIncludeLeft(),
	})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "list members failed", "conv", req.GetConv(), "uid", c.UID())
		return nil
	}

	// 成员按 uid 升序返回(ConvService 的 ORDER BY uid),分页游标就是
	// 「上一页最后一个 uid」—— 用 uid 而不是下标,因为两次请求之间成员可能
	// 变化,下标会漂移。
	members := resp.GetMembers()
	if after := req.GetAfterUid(); after > 0 {
		i := 0
		for i < len(members) && members[i].GetUid() <= after {
			i++
		}
		members = members[i:]
	}

	// 帧预算:ConvInfo 的变长字段(name/avatar/announcement)也要占预算,
	// 否则「成员刚好装下、info 把帧撑爆」照样整帧丢弃。每条成员按 16 字节
	// 估(uid/role/state/muted_until/joined_ms 五个 varint + tag),偏大。
	infoCost := len(resp.GetInfo().GetName()) + len(resp.GetInfo().GetAvatar()) +
		len(resp.GetInfo().GetAnnouncement()) + 128
	kept, truncated := frameBudget(h.maxFrame-infoCost, members, func(m *convv1.ConvMember) int {
		return 16
	})
	var nextUID int64
	if n := len(kept); n > 0 {
		nextUID = kept[n-1].GetUid()
	}
	h.reply(c, f.Seq, CmdConvMembersResult, &gatewayv1.ConvMembersResult{
		Members: kept,
		Info:    resp.GetInfo(),
		HasMore: truncated,
		NextUid: nextUID,
	})
	return nil
}
