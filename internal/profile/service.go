package profile

import (
	"context"
	"log/slog"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/caller"
	profilev1 "github.com/plsenp/linkx/proto/linkx/profile/v1"
)

// ProfileStore 是 Service 依赖的存储能力。*Store 实现它,单测用 fake。
//
// 接口与实现分开:Service 的价值在协议边界(字段映射、uid 校验、截断、
// 错误映射),这些不该要求一个真的 PG 才能测。而"upsert 到底会不会覆盖"
// 这类语义必须用真 PG 验(见 store_integration_test.go)—— 两边的测试
// 各管一层,互不替代。
type ProfileStore interface {
	UpsertProfiles(ctx context.Context, profiles []Profile) (int, error)
	BatchGetProfiles(ctx context.Context, uids []int64) ([]Profile, error)
}

// ServiceConfig 是 Service 的装配参数。
type ServiceConfig struct {
	Store  ProfileStore
	Logger *slog.Logger
}

// Service 实现 ProfileService。
//
// 写权限**不在这里判定**:它在 internal/caller 的调用方白名单里(按完整
// 方法名授权,默认拒绝)。为什么不在 Service 里再查一遍:那会变成第二份
// "谁能写"的配置,两处不一致时以哪处为准说不清。
//
// 部署时必须给业务方显式加一行:
//
//	"/linkx.profile.v1.ProfileService/UpsertProfiles"
//
// 否则同步调用会直接 PermissionDenied。这是刻意的故障方向:漏配只会导致
// 资料写不进来(读端还能用 uid 兜底),不会导致谁都能改别人的名字。
// 示例见 cmd/core/config.example.json 与 cmd/ingress/config.example.json
// 里的 "oa" 调用方。
type Service struct {
	profilev1.UnimplementedProfileServiceServer

	st  ProfileStore
	log *slog.Logger
}

// NewService 装配 ProfileService。
//
// 不返回 error:这里没有可选依赖。Store 由装配点(NewEntry)固定传入真实
// 实现;万一传了 nil,第一次 RPC 就会 panic —— 那是装配错误,应该在启动
// 时就暴露,而不是变成"服务起来了但所有请求都失败"。
func NewService(cfg ServiceConfig) *Service {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{st: cfg.Store, log: cfg.Logger}
}

// 编译期确认协议实现完整:proto 将来加方法时这里会编译失败,而不是运行期
// 掉进 UnimplementedProfileServiceServer。
var _ profilev1.ProfileServiceServer = (*Service)(nil)

// UpsertProfiles 批量写入/更新资料。
//
// 语义是**幂等覆盖**(真正的覆盖发生在 SQL 的 ON CONFLICT DO UPDATE):
// 同一批数据重放多少次结果都一样(updated_ms 除外,它是最后一次同步时间)。
// 业务方同步任务失败重试时不需要额外去重。
//
// 校验只做一条:uid 必须为正。它不是性能限制,而是数据正确性 —— uid=0
// 或负数不可能对应一个用户,写进去之后没有任何查询会命中,只会在库里留下
// 一行永远解释不清的数据。而且同步任务通常按页拉取,把"上游给了脏数据"
// 变成一次显式的 InvalidArgument,比静默跳过更容易在上游发现。
//
// name/avatar 不做长度限制:text 本身不设上限,真要限制也该在业务方的
// 用户模型里 —— 在这里拦只会让"名字超长的用户同步失败",而不是变短。
func (s *Service) UpsertProfiles(ctx context.Context, req *profilev1.UpsertProfilesRequest) (*profilev1.UpsertProfilesResponse, error) {
	in := req.GetProfiles()
	if len(in) == 0 {
		// 空批是合法输入(同步任务按页拉取,最后一页可能为空),不必开事务,
		// 也不必把它当成调用方的错误。
		return &profilev1.UpsertProfilesResponse{}, nil
	}
	out := make([]Profile, 0, len(in))
	for i, p := range in {
		if p.GetUid() <= 0 {
			return nil, status.Errorf(codes.InvalidArgument,
				"profiles[%d]: uid must be positive, got %d", i, p.GetUid())
		}
		// 故意不读 p.GetUpdatedMs():updated_ms 由 Store 在写时填。协议里
		// 保留这个字段是为了让读端和写端复用同一个 message,不代表调用方
		// 能决定它(见 Profile 类型注释)。
		out = append(out, Profile{UID: p.GetUid(), Name: p.GetName(), Avatar: p.GetAvatar()})
	}
	n, err := s.st.UpsertProfiles(ctx, out)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "upsert profiles: %v", err)
	}
	// 低频写,带调用方名字记一条:"谁在什么时候同步了多少人"是 caller 白名单
	// 之外唯一能对账的线索(白名单只说明"有权写",不说明"写了什么")。
	callerName := ""
	if id, ok := caller.FromContext(ctx); ok {
		callerName = id.Name
	}
	s.log.Info("profiles upserted", "caller", callerName, "rows", n)
	return &profilev1.UpsertProfilesResponse{Upserted: int32(n)}, nil
}

// BatchGetProfiles 批量取资料。未知 uid 不出现在结果里。
//
// 越界截断在这里做一次(Store 里还有一次):Service 是 RPC 边界,客户端
// 传一万个 uid 时截断应该发生在进查询之前,同时留一条日志说明发生了什么 ——
// 否则"为什么只回来了 200 个"会变成一次无从查起的排查(与 read.GetReads
// 的处理一致)。Store 那次不是重复:Store 也是给内部调用方用的,它的契约
// 必须自洽。
func (s *Service) BatchGetProfiles(ctx context.Context, req *profilev1.BatchGetProfilesRequest) (*profilev1.BatchGetProfilesResponse, error) {
	uids := req.GetUids()
	if len(uids) == 0 {
		// 空请求(客户端还没攒够 uid 时就会发)返回空结果,不是 InvalidArgument:
		// 对读路径来说"没有要查的"和"查了但都没有"对调用方是同一件事。
		return &profilev1.BatchGetProfilesResponse{}, nil
	}
	if len(uids) > MaxBatchGetUIDs {
		s.log.Warn("BatchGetProfiles: uids truncated", "want", len(uids), "max", MaxBatchGetUIDs)
		uids = uids[:MaxBatchGetUIDs]
	}
	ps, err := s.st.BatchGetProfiles(ctx, uids)
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "batch get profiles: %v", err)
	}
	out := make([]*profilev1.Profile, 0, len(ps))
	for _, p := range ps {
		out = append(out, &profilev1.Profile{
			Uid:       p.UID,
			Name:      p.Name,
			Avatar:    p.Avatar,
			UpdatedMs: p.UpdatedMS,
		})
	}
	return &profilev1.BatchGetProfilesResponse{Profiles: out}, nil
}
