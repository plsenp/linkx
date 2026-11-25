package adminclient_test

import (
	"context"
	"crypto/subtle"
	"net"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/plsenp/linkx/proto/linkx/admin/v1"
	"github.com/plsenp/linkx/sdk/adminclient"
)

// tokenInterceptor 是服务端鉴权的测试替身:与 internal/admin 的同名实现
// 语义一致(空令牌 fail-closed、constant-time 比较)。这里自己写一份而不是
// import 服务端包 —— SDK 是独立 module,不能依赖服务端 internal。
func tokenInterceptor(token string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if token == "" {
			return nil, status.Error(codes.Unauthenticated, "admin token not configured")
		}
		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}
		vals := md.Get(adminclient.HeaderAdminToken)
		if len(vals) == 0 {
			return nil, status.Error(codes.Unauthenticated, "missing admin token header")
		}
		if subtle.ConstantTimeCompare([]byte(vals[0]), []byte(token)) != 1 {
			return nil, status.Error(codes.Unauthenticated, "invalid admin token")
		}
		return handler(ctx, req)
	}
}

type fakeAdmin struct {
	adminv1.UnimplementedAdminServiceServer
	gotConv string
}

func (f *fakeAdmin) GetConv(_ context.Context, req *adminv1.GetConvRequest) (*adminv1.GetConvResponse, error) {
	f.gotConv = req.GetConv()
	return &adminv1.GetConvResponse{}, nil
}

func newServer(t *testing.T, token string) (*bufconn.Listener, *fakeAdmin) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	fake := &fakeAdmin{}
	gs := grpc.NewServer(grpc.ChainUnaryInterceptor(tokenInterceptor(token)))
	adminv1.RegisterAdminServiceServer(gs, fake)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return lis, fake
}

func dialBuf(t *testing.T, lis *bufconn.Listener, token string) (*adminclient.Client, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return adminclient.Dial(ctx, adminclient.Options{
		Addr:  "passthrough:///bufnet",
		Token: token,
		DialOptions: []grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
	})
}

func TestAdminClientTokenAccepted(t *testing.T) {
	lis, fake := newServer(t, "s3")
	c, err := dialBuf(t, lis, "s3")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	if _, err := c.Svc().GetConv(context.Background(), &adminv1.GetConvRequest{Conv: "c1"}); err != nil {
		t.Fatalf("GetConv: %v", err)
	}
	if fake.gotConv != "c1" {
		t.Fatalf("server saw conv %q", fake.gotConv)
	}
}

func TestAdminClientWrongTokenRejected(t *testing.T) {
	lis, _ := newServer(t, "s3")
	c, err := dialBuf(t, lis, "wrong")
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer c.Close()
	_, err = c.Svc().GetConv(context.Background(), &adminv1.GetConvRequest{Conv: "c1"})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("wrong token => %v, want Unauthenticated", err)
	}
}

func TestAdminClientRequiresToken(t *testing.T) {
	if _, err := adminclient.Dial(context.Background(), adminclient.Options{Addr: "bufnet"}); err == nil {
		t.Fatal("empty token must fail at Dial")
	}
}
