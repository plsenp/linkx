package server

import (
	"context"
	"fmt"

	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
)

// SendAsService 以 req.AsUid 的身份写入一条 Content 消息。
//
// 权限:服务端按调用方配置校验(绑定的 uid、允许的 content 类型、方法白名单),
// 不信任 req.AsUid 的字面值。返回的 SendAck 里 Seq 是这条消息在会话内的序号;
// Dup=true 表示命中了 cmid 去重(重试安全)。
func (c *Client) SendAsService(ctx context.Context, req *ingressv1.SendAsServiceRequest) (*ingressv1.SendAck, error) {
	resp, err := c.ingress.SendAsService(ctx, req)
	if err != nil {
		return nil, wrapRPC("IngressService.SendAsService", err)
	}
	switch result := resp.GetResult().(type) {
	case *ingressv1.SendAsServiceResponse_Ok:
		return result.Ok, nil
	case *ingressv1.SendAsServiceResponse_Error:
		return nil, &BusinessError{Code: result.Error.GetCode(), Message: result.Error.GetMsg()}
	default:
		return nil, fmt.Errorf("linkx/server: SendAsService 返回了未识别的结果类型 %T", result)
	}
}

// Revoke 撤回一条消息(以 req.Uid 为操作者)。正文由服务端构造,调用方只给 target_seq。
//
// 注意:返回的 Seq 是**撤回记录自己**的 seq,不是 target_seq。
func (c *Client) Revoke(ctx context.Context, req *ingressv1.RevokeRequest) (*ingressv1.SendAck, error) {
	resp, err := c.ingress.Revoke(ctx, req)
	if err != nil {
		return nil, wrapRPC("IngressService.Revoke", err)
	}
	switch result := resp.GetResult().(type) {
	case *ingressv1.RevokeResponse_Ok:
		return result.Ok, nil
	case *ingressv1.RevokeResponse_Error:
		return nil, &BusinessError{Code: result.Error.GetCode(), Message: result.Error.GetMsg()}
	default:
		return nil, fmt.Errorf("linkx/server: Revoke 返回了未识别的结果类型 %T", result)
	}
}

// UpdateCardState 追加一条卡片状态更新记录(业务系统调用)。
//
// 原卡片消息不会被改写:linkx 用「追加记录」表达状态变化(与撤回同一套
// 哲学),客户端按 target_seq 找到卡片、revision 更大才应用。
//
// caller 必须是卡片发送者(bot)本人:服务端会校验调用方绑定 uid 与卡片
// 发送者一致,所以 oax 的 caller 配置必须是 bot 的 uid。
func (c *Client) UpdateCardState(ctx context.Context, req *ingressv1.UpdateCardStateRequest) (*ingressv1.SendAck, error) {
	resp, err := c.ingress.UpdateCardState(ctx, req)
	if err != nil {
		return nil, wrapRPC("IngressService.UpdateCardState", err)
	}
	switch result := resp.GetResult().(type) {
	case *ingressv1.UpdateCardStateResponse_Ok:
		return result.Ok, nil
	case *ingressv1.UpdateCardStateResponse_Error:
		return nil, &BusinessError{Code: result.Error.GetCode(), Message: result.Error.GetMsg()}
	default:
		return nil, fmt.Errorf("linkx/server: UpdateCardState 返回了未识别的结果类型 %T", result)
	}
}
