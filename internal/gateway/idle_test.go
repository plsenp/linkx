package gateway

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// TestPushRejectsTooManyUIDs 验证 GW-05 的 uid 上限:
// gRPC 4MB 请求能塞进几十万 uid,不设上限时后续 make/map 预分配会放大成
// 内存尖峰。超限必须在入口就拒掉。
func TestPushRejectsTooManyUIDs(t *testing.T) {
	s := NewPushService(nil, defaultMaxPayload, testLogger()) // 上限检查在 reg 使用之前
	uids := make([]int64, maxPushUIDs+1)
	for i := range uids {
		uids[i] = int64(i + 1)
	}
	_, err := s.Push(context.Background(), &gatewayv1.PushRequest{
		Uids: uids,
		Msg:  &gatewayv1.Push{Conv: "g:1", Seq: 1, Sender: "1001", Body: []byte("x")},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v, want InvalidArgument", status.Code(err))
	}
	if !strings.Contains(status.Convert(err).Message(), "too many uids") {
		t.Fatalf("err = %v, want 提到的上限", err)
	}
}
