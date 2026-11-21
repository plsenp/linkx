package server

import (
	"context"

	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// MarkRead 上报已读位置。幂等、只前进;失败可直接丢弃(下次打开会话再报)。
func (c *Client) MarkRead(ctx context.Context, req *readv1.MarkReadRequest) (*readv1.MarkReadResponse, error) {
	resp, err := c.read.MarkRead(ctx, req)
	if err != nil {
		return nil, wrapRPC("ReadService.MarkRead", err)
	}
	return resp, nil
}

// GetReads 查已读位置(实时回执丢失时的兜底)。
func (c *Client) GetReads(ctx context.Context, req *readv1.GetReadsRequest) (*readv1.GetReadsResponse, error) {
	resp, err := c.read.GetReads(ctx, req)
	if err != nil {
		return nil, wrapRPC("ReadService.GetReads", err)
	}
	return resp, nil
}

// ListDialogs 返回某用户的群会话与未读数(单聊不在其中)。
func (c *Client) ListDialogs(ctx context.Context, req *readv1.ListDialogsRequest) (*readv1.ListDialogsResponse, error) {
	resp, err := c.read.ListDialogs(ctx, req)
	if err != nil {
		return nil, wrapRPC("ReadService.ListDialogs", err)
	}
	return resp, nil
}
