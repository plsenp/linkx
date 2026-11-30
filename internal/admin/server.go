package admin

import (
	"log/slog"

	"github.com/jackc/pgx/v5/pgxpool"
	adminv1 "github.com/plsenp/linkx/proto/linkx/admin/v1"
	"google.golang.org/grpc"

	"github.com/plsenp/linkx/internal/app"
)

// NewServer 装好 admin 的 gRPC server:service + token 拦截器。
//
// 与用户 RPC 分开建 server 而不是把拦截器混进现有 gs:两个监听端口
// 是有意的网络边界 —— 用户 RPC 可能暴露公网,admin 端口在部署上
// 只绑内网/本机。合并的话,「把 admin 也暴露了」只需要一个端口配置
// 错误;分开则必须显式写下第二个监听地址,配置审阅时看得见。
//
// 调用方负责 net.Listen 与 Serve;停机走调用方的统一逻辑。
// token 传空也允许(拦截器会拒绝所有请求)—— 让「忘了配密钥」
// 表现为显式的 401 而不是启动失败,进程其他功能不受影响。
func NewServer(pool *pgxpool.Pool, token string, log *slog.Logger, opts ...grpc.ServerOption) *grpc.Server {
	// 调用方选项在前(观测拦截器在最外层),令牌校验在最后一道。
	opts = append(opts, grpc.ChainUnaryInterceptor(TokenUnaryInterceptor(token)))
	opts = append(opts, app.ServerOptions()...)
	gs := grpc.NewServer(opts...)
	adminv1.RegisterAdminServiceServer(gs, NewService(NewStore(pool)))
	log.Info("admin service registered")
	return gs
}
