package gateway

import (
	"context"
	"errors"
)

// ErrAuthFailed 是 token 无效的统一错误。不要向客户端区分"不存在"与"过期":
// 那等于给出枚举 oracle。
var ErrAuthFailed = errors.New("gateway: authentication failed")

// Authenticator 把 token 换成 uid。
//
// device 是客户端声明的设备标识,原样往下传,由实现决定要不要用。传它的
// 理由是「同一 token 出现在多个设备上」是认证服务能做的判断,而网关只看得见
// 自己这一条连接。**它是客户端可控的,不能作为授权依据** —— 授权归认证服务。
//
// 返回 uid,不返回 device:device 用于顶号判定,不承担安全语义。
// 实现必须并发安全(每条连接的 OnMessage 都会调)。
type Authenticator interface {
	Authenticate(ctx context.Context, token, device string) (uid int64, err error)
}

// AuthenticatorFunc 让函数直接满足接口,便于测试与接入方注入。
type AuthenticatorFunc func(ctx context.Context, token, device string) (int64, error)

func (f AuthenticatorFunc) Authenticate(ctx context.Context, token, device string) (int64, error) {
	return f(ctx, token, device)
}

// StaticTokens 是开发与联调用的静态 token 表(token → uid)。
//
// 生产不要用它:token 存在配置文件里、无法吊销、没有过期。生产走
// authclient(它调独立的认证服务),接口保持不变。
type StaticTokens map[string]int64

func (s StaticTokens) Authenticate(_ context.Context, token, _ string) (int64, error) {
	// 空 token 一律拒绝:即使配置里误写了 "" → uid 也不能放行。
	if token == "" {
		return 0, ErrAuthFailed
	}
	uid, ok := s[token]
	if !ok || uid <= 0 {
		return 0, ErrAuthFailed
	}
	return uid, nil
}
