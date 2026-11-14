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
// 只返回 uid,不返回 device:device 由客户端声明,用于顶号判定,不承担安全语义。
// 实现必须并发安全(每条连接的 OnMessage 都会调)。
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (uid int64, err error)
}

// AuthenticatorFunc 让函数直接满足接口,便于测试与接入方注入。
type AuthenticatorFunc func(ctx context.Context, token string) (int64, error)

func (f AuthenticatorFunc) Authenticate(ctx context.Context, token string) (int64, error) {
	return f(ctx, token)
}

// StaticTokens 是开发与联调用的静态 token 表(token → uid)。
//
// 生产不要用它:token 存在配置文件里、无法吊销、没有过期。正式实现应校验
// 签名或查会话服务,但接口保持不变。
type StaticTokens map[string]int64

func (s StaticTokens) Authenticate(_ context.Context, token string) (int64, error) {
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
