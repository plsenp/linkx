package gateway

// 用户资料的批量查询:CMD_PROFILES / CMD_PROFILES_RESULT。
//
// 为什么网关要代理一条"查资料"的命令,而不是让客户端自己调 ProfileService:
// 客户端只有长连接一条通道,没有 gRPC;而资料是会话列表、群成员、消息气泡
// 都要用的高频数据。放在网关里做批量,客户端一次问一批 uid,比每个 uid
// 单独问省一个数量级的往返。
//
// 一次最多 200 个:上限放在网关是为了挡住"客户端一次问一万人"的请求,
// ProfileService 自己也有同样的截断(双保险,两处的理由不同:网关防滥用,
// 服务端防内部调用方误用)。

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/gwx"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	profilev1 "github.com/plsenp/linkx/proto/linkx/profile/v1"
)

// maxProfilesPerQuery 是一次查询的 uid 上限,与 ProfileService.MaxBatchGetUIDs 一致。
const maxProfilesPerQuery = 200

// Profiles 是网关对用户资料的窄依赖。
type Profiles interface {
	BatchGetProfiles(ctx context.Context, req *profilev1.BatchGetProfilesRequest) (*profilev1.BatchGetProfilesResponse, error)
}

func (h *Handler) handleProfiles(c gwx.Conn, f *gwx.Frame) error {
	if h.profiles == nil {
		h.replyError(c, f.Seq, CodeInternal, "profiles are not available on this gateway")
		return nil
	}
	var req gatewayv1.ProfilesRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed profiles payload")
		return nil
	}
	uids := req.GetUids()
	if len(uids) > maxProfilesPerQuery {
		uids = uids[:maxProfilesPerQuery]
	}
	// 空请求直接回空结果:没有 uid 要查不是错误,客户端本地缓存已经全了。
	if len(uids) == 0 {
		h.reply(c, f.Seq, CmdProfilesResult, &gatewayv1.ProfilesResult{})
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()

	resp, err := h.profiles.BatchGetProfiles(ctx, &profilev1.BatchGetProfilesRequest{Uids: uids})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "batch get profiles failed", "count", len(uids))
		return nil
	}
	h.reply(c, f.Seq, CmdProfilesResult, &gatewayv1.ProfilesResult{
		Profiles: resp.GetProfiles(),
	})
	return nil
}
