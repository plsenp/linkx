package profile

// 写路径的授权测试:UpsertProfiles 只允许被 caller 白名单**显式授权**的
// 调用方调用。
//
// 权限判定不在 Service,而在 internal/caller 的拦截器(按完整方法名授权,
// 默认拒绝)。这个测试钉住的正是"部署配了什么决定谁能写"这条契约:
// 同一个 server 上,gateway 的身份只能读、业务方(oa)才能写、没配过的
// 调用方连读都不行。哪天有人把 RPC 改名或把注册点换掉,这里会红。
//
// 方法名故意写成字面量(而不是 profilev1 的常量):部署配置里配的也是
// 字面量,proto 改包名/服务名时这个测试应该失败,而不是悄悄跟着变。

import (
	"context"
	"net"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/plsenp/linkx/internal/caller"
	profilev1 "github.com/plsenp/linkx/proto/linkx/profile/v1"
)

const (
	mUpsert    = "/linkx.profile.v1.ProfileService/UpsertProfiles"
	mBatchGet  = "/linkx.profile.v1.ProfileService/BatchGetProfiles"
	testTOA    = "tk-oa"
	testTGW    = "tk-gateway"
	testTOAStr = "oa"
)

// startAuthed 起一个装了调用方鉴权的真实 gRPC server(bufconn,不占端口),
// 返回按给定身份连上来的 client。与 internal/clients/ingressclient 的
// startAuthed 同一模式:验证"令牌 → 身份 → 方法授权"整条链路,而不只是
// caller 包内部的字符串匹配。
func startAuthed(t *testing.T, st ProfileStore) (dial func(name, token string) profilev1.ProfileServiceClient) {
	t.Helper()
	settings := caller.Settings{
		// Enabled 不配 = 开启(默认拒绝)。这里显式列出调用方,模拟生产配置。
		Callers: caller.Config{
			// 业务方:唯一被授权写资料的调用方,读写都要。
			testTOAStr: {Token: testTOA, Allow: []string{mUpsert, mBatchGet}},
			// 网关:只能读。它要渲染"谁发的",但绝不该能改别人名字。
			"gateway": {Token: testTGW, Allow: []string{mBatchGet}},
		},
	}
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(settings.ServerOptions()...)
	profilev1.RegisterProfileServiceServer(gs, newTestService(st))
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	return func(name, token string) profilev1.ProfileServiceClient {
		opts := append([]grpc.DialOption{
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		}, caller.DialOptions(name, token)...)
		conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
		if err != nil {
			t.Fatalf("dial bufconn: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return profilev1.NewProfileServiceClient(conn)
	}
}

func TestUpsertRequiresAuthorizedCaller(t *testing.T) {
	st := newFakeStore()
	dial := startAuthed(t, st)
	ctx := context.Background()
	upReq := upsertReq(&profilev1.Profile{Uid: 1001, Name: "张三"})

	// 网关的令牌是有效的,但它只被授权读:写必须被挡在方法白名单上。
	// 错误是 PermissionDenied 而不是 Unauthenticated —— 认证过了才知道
	// "你不该调这个",后者会让人误以为令牌配错了。
	_, err := dial("gateway", testTGW).UpsertProfiles(ctx, upReq)
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("gateway 调 UpsertProfiles 的错误 = %v, want PermissionDenied", err)
	}
	if len(st.upCalls) != 0 {
		t.Fatalf("被授权的写操作到了 Store? %d 次", len(st.upCalls))
	}

	// 业务方被显式授权,可以写。
	res, err := dial(testTOAStr, testTOA).UpsertProfiles(ctx, upReq)
	if err != nil {
		t.Fatalf("oa 调 UpsertProfiles: %v", err)
	}
	if res.GetUpserted() != 1 {
		t.Fatalf("upserted = %d, want 1", res.GetUpserted())
	}

	// 网关可以读(端到端拿到资料),且只拿到已同步的那一条。
	got, err := dial("gateway", testTGW).BatchGetProfiles(ctx,
		&profilev1.BatchGetProfilesRequest{Uids: []int64{1001, 1002}})
	if err != nil {
		t.Fatalf("gateway 调 BatchGetProfiles: %v", err)
	}
	if len(got.GetProfiles()) != 1 || got.GetProfiles()[0].GetUid() != 1001 {
		t.Fatalf("batch get = %+v", got.GetProfiles())
	}

	// 没配置过的调用方:连"身份存在"都不确认(Unauthenticated),读也调不动。
	_, err = dial("stranger", "tk-stranger").BatchGetProfiles(ctx,
		&profilev1.BatchGetProfilesRequest{Uids: []int64{1001}})
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("未配置调用方的错误 = %v, want Unauthenticated", err)
	}
}

func TestBatchGetWorksWithoutWritePermission(t *testing.T) {
	// 反向确认:只读权限足以完成网关的批量读,不需要为了读去放开写。
	st := newFakeStore()
	st.profiles[1001] = Profile{UID: 1001, Name: "张三"}
	dial := startAuthed(t, st)

	got, err := dial("gateway", testTGW).BatchGetProfiles(context.Background(),
		&profilev1.BatchGetProfilesRequest{Uids: []int64{1001}})
	if err != nil {
		t.Fatalf("gateway 调 BatchGetProfiles: %v", err)
	}
	if len(got.GetProfiles()) != 1 || got.GetProfiles()[0].GetName() != "张三" {
		t.Fatalf("batch get = %+v", got.GetProfiles())
	}
}
