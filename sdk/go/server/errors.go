package server

import (
	"fmt"

	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// BusinessError 是服务端明确拒绝(oneof BusiError)的业务错误。
//
// 它与 gRPC status 是两个不同的东西,不能混:
//   - 业务拒绝 = 请求本身不成立,**不要重试**;
//   - gRPC status = 传输/内部故障,**可能重试**(见 Retryable)。
type BusinessError struct {
	Code    ingressv1.BusiCode
	Message string
}

func (e *BusinessError) Error() string {
	return fmt.Sprintf("linkx 业务拒绝(%s): %s", e.Code, e.Message)
}

// AsBusinessError 判断并取出业务拒绝。
func AsBusinessError(err error) (*BusinessError, bool) {
	be, ok := err.(*BusinessError)
	return be, ok
}

// Retryable 给出"这个错误能不能原样重试"的默认判断:
//
//   - 业务拒绝:false;
//   - Unavailable / DeadlineExceeded / ResourceExhausted / Aborted / Internal:true
//     (send 类 RPC 重试安全:cmid 幂等;读类 RPC 天然只读);
//   - 其余(Unauthenticated / PermissionDenied / InvalidArgument / NotFound /
//     FailedPrecondition / Unimplemented / Canceled):false。
//
// 非 gRPC status 的错误(通常是连接/DNS 层)按可重试处理,但调用方仍应设上限。
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	if _, ok := AsBusinessError(err); ok {
		return false
	}
	st, ok := status.FromError(err)
	if !ok {
		return true
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.ResourceExhausted,
		codes.Aborted, codes.Internal:
		return true
	default:
		return false
	}
}

// wrapRPC 给 gRPC 错误加上调用上下文,同时保留 status 供 status.Code 提取。
func wrapRPC(method string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("linkx/server: %s: %w", method, err)
}
