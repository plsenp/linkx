package gateway

import (
	"context"

	"github.com/plsenp/linkx/internal/authcontract"
)

// ErrAuthFailed / Authenticator / AuthenticatorFunc 的契约已下沉到
// internal/authcontract(CL-01):authclient 曾经为了拿它们反向 import
// gateway,导致 media 链入整套 gwx。这里保留别名,包内与调用方代码不变。
var ErrAuthFailed = authcontract.ErrAuthFailed

// Authenticator 把 token 换成 uid(见 authcontract 的接口注释)。
type Authenticator = authcontract.Authenticator

// AuthenticatorFunc 让函数直接满足接口,便于测试与接入方注入。
type AuthenticatorFunc = authcontract.AuthenticatorFunc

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
