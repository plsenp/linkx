package gateway

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/plsenp/gwx"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// 已读位置的三条命令。
//
// 一个共同点:**失败都不断连接**。已读是尽力而为的状态上报,失败了客户端
// 下次打开会话再报一次就补回来了。为它踢掉一条连接,代价远大于收益 ——
// 而 Send 必须断,因为那条记录状态不可知,继续处理后续帧会让确认顺序与
// seq 顺序错位。两者的差别不在"严重程度",在"重发是否安全"。

func (h *Handler) handleRead(c gwx.Conn, f *gwx.Frame) error {
	if h.reads == nil {
		h.replyError(c, f.Seq, CodeInternal, "read position is not available on this gateway")
		return nil
	}
	var req gatewayv1.ReadRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed read payload")
		return nil
	}
	if req.Conv == "" {
		h.replyError(c, f.Seq, CodeBadRequest, "conv is required")
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()
	resp, err := h.reads.MarkRead(ctx, &readv1.MarkReadRequest{
		// uid 取自连接,不接受客户端自报:否则任何人都能把别人的红点清掉。
		Uid:  c.UID(),
		Conv: req.Conv,
		Seq:  req.Seq,
	})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "mark read failed", "conv", req.Conv, "uid", c.UID())
		return nil
	}
	h.reply(c, f.Seq, CmdReadAck, &gatewayv1.ReadAck{
		Conv:    resp.GetState().GetConv(),
		LastSeq: resp.GetState().GetLastSeq(),
	})
	return nil
}

func (h *Handler) handleReadQuery(c gwx.Conn, f *gwx.Frame) error {
	if h.reads == nil {
		h.replyError(c, f.Seq, CodeInternal, "read position is not available on this gateway")
		return nil
	}
	var req gatewayv1.ReadQuery
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed read query")
		return nil
	}
	if req.Conv == "" {
		h.replyError(c, f.Seq, CodeBadRequest, "conv is required")
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()
	resp, err := h.reads.GetReads(ctx, &readv1.GetReadsRequest{
		Uid:  c.UID(),
		Conv: req.Conv,
		Uids: req.Uids,
	})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "read query failed", "conv", req.Conv, "uid", c.UID())
		return nil
	}
	h.reply(c, f.Seq, CmdReadQueryResult, &gatewayv1.ReadQueryResult{Reads: resp.GetReads()})
	return nil
}

func (h *Handler) handleDialogs(c gwx.Conn, f *gwx.Frame) error {
	if h.reads == nil {
		h.replyError(c, f.Seq, CodeInternal, "dialogs are not available on this gateway")
		return nil
	}
	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()
	resp, err := h.reads.ListDialogs(ctx, &readv1.ListDialogsRequest{Uid: c.UID()})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "list dialogs failed", "uid", c.UID())
		return nil
	}

	// 会话列表可能很长,但每条只有四个整数。这里不做帧预算裁剪:
	// 200 个会话 × 每个约 30 字节 ≈ 6KB,离 64KB 的上限还差一个数量级。
	// 真要撑爆的话说明一个用户有几千个群,那时该做的是分页,不是裁剪 ——
	// 裁剪会让客户端以为"我的群变少了"。
	h.reply(c, f.Seq, CmdDialogsResult, &gatewayv1.DialogsResult{Dialogs: resp.GetDialogs()})
	return nil
}
