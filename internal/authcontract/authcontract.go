// Package authcontract 是 token 认证的中立契约。
//
// 它原先定义在 internal/gateway。authclient(客户端)为了拿 Authenticator
// 与 ErrAuthFailed 反向 import 了 gateway,而 gateway 又 import gwx ——
// 于是 media 二进制只为一次 token 校验就链入了 11 个 gwx 包(依赖图倒挂、
// 二进制膨胀、改网关协议牵动媒体服务)。
//
// 契约放中立包后:gateway、authclient、media 都只依赖这里,谁也不需要
// 为了一个接口去 import 传输栈。
package authcontract

import (
	"context"
	"errors"
)

// ErrAuthFailed 是 token 无效的统一错误。不要向客户端区分「不存在」与
// 「过期」:那等于给出枚举 oracle。
var ErrAuthFailed = errors.New("auth: authentication failed")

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
