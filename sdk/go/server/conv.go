package server

import (
	"context"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
)

// 群管理。actingUID 是操作者身份,由服务端校验权限(建群/加人/踢人/解散各有规则),
// SDK 不做本地判定。

// CreateConv 建群。convID 由调用方生成(不要用 "p:" 前缀,那是单聊约定)。
func (c *Client) CreateConv(ctx context.Context, convID string, ownerUID int64) error {
	_, err := c.conv.CreateConv(ctx, &convv1.CreateConvRequest{ConvId: convID, OwnerUid: ownerUID})
	return wrapRPC("ConvService.CreateConv", err)
}

// AddMember 把 uid 加入群。
func (c *Client) AddMember(ctx context.Context, convID string, actorUID, uid int64) error {
	_, err := c.conv.AddMember(ctx, &convv1.AddMemberRequest{ConvId: convID, ActorUid: actorUID, Uid: uid})
	return wrapRPC("ConvService.AddMember", err)
}

// RemoveMember 移除成员。actorUID == uid 表示主动退群,否则是踢人。
func (c *Client) RemoveMember(ctx context.Context, convID string, actorUID, uid int64) error {
	_, err := c.conv.RemoveMember(ctx, &convv1.RemoveMemberRequest{ConvId: convID, ActorUid: actorUID, Uid: uid})
	return wrapRPC("ConvService.RemoveMember", err)
}

// DissolveConv 解散群。
func (c *Client) DissolveConv(ctx context.Context, convID string, actorUID int64) error {
	_, err := c.conv.DissolveConv(ctx, &convv1.DissolveConvRequest{ConvId: convID, ActorUid: actorUID})
	return wrapRPC("ConvService.DissolveConv", err)
}
