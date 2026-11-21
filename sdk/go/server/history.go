package server

import (
	"context"

	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
)

// HistoryList 取一段历史(热表)。结果按 seq 升序,与 Direction 无关。
//
// 权限由服务端校验(单聊双方/群成员)。更早的冷数据走导出任务
// (History().CreateExport / GetExport),不在本方法里。
func (c *Client) HistoryList(ctx context.Context, req *historyv1.ListRequest) (*historyv1.ListResponse, error) {
	resp, err := c.history.List(ctx, req)
	if err != nil {
		return nil, wrapRPC("HistoryService.List", err)
	}
	return resp, nil
}
