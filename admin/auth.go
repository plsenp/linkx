package admin

import (
	"context"
	"crypto/subtle"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// TokenKey 是管理密钥的 metadata 键。不用 authorization/Bearer:
// 那个头在用户 RPC 语义里是「用户 token + 认证服务」,混用同一个头
// 会让两套凭证体系在网关日志、tracing 里看起来像一回事。管理密钥
// 是另一回事,用不同的名字让它从一开始就长得不一样。
const TokenKey = "x-admin-token"

// TokenUnaryInterceptor 校验管理密钥。
//
// fail-closed:token 为空(没配置)时拒绝所有请求。宁可启动后一个
// 管理查询都不可用(错误信息会指明原因),也不要出现「没配密钥就
// 裸奔」的静默退化。密钥比较用 constant-time:管理密钥是长期凭据,
// 计时侧信道对它比对一次性用户 token 更有价值。
func TokenUnaryInterceptor(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if token == "" {
			return nil, status.Error(codes.Unauthenticated, "admin token not configured; refusing all requests")
		}
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		vals := md.Get(TokenKey)
		if len(vals) == 0 {
			return nil, status.Errorf(codes.Unauthenticated, "metadata %s is required", TokenKey)
		}
		if subtle.ConstantTimeCompare([]byte(vals[0]), []byte(token)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid admin token")
		}
		return handler(ctx, req)
	}
}
