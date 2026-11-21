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
