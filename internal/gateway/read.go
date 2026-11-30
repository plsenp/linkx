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
	// 旧客户端发空 payload(CMD_DIALOGS 原本是空请求),按第一页处理。
	var req gatewayv1.DialogsRequest
	if len(f.Payload) > 0 {
		if err := proto.Unmarshal(f.Payload, &req); err != nil {
			h.replyError(c, f.Seq, CodeBadRequest, "malformed dialogs payload")
			return nil
		}
	}
	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()
	// 分页下沉到读服务:SQL 按 conv_id keyset 分页,不再把全部会话拉回网关
	// 再过滤。limit 取一页的默认值(500),帧预算在下面还会再截断一次。
	resp, err := h.reads.ListDialogs(ctx, &readv1.ListDialogsRequest{
		Uid:       c.UID(),
		AfterConv: req.GetAfterConv(),
		Limit:     500,
	})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "list dialogs failed", "uid", c.UID())
		return nil
	}

	// 会话按 conv_id 升序返回(SQL ORDER BY m.conv_id),游标是上一页最后
	// 一条的 conv_id —— 用 conv_id 而不是下标,两次请求之间加群/退群不会
	// 让分页漂移。分页已在读服务的 SQL 里做;这里再过滤一次是防御
	// (读服务返回的数据超出游标时也不会串页)。
	dialogs := resp.GetDialogs()
	if after := req.GetAfterConv(); after != "" {
		i := 0
		for i < len(dialogs) && dialogs[i].GetConv() <= after {
			i++
		}
		dialogs = dialogs[i:]
	}

	// 帧预算:每条 = conv/name/avatar 三个变长字段 + 五个 varint 与 tag。
	// 按实际长度估,再加 48 字节固定开销(偏大,截断宁早不晚)。
	kept, truncated := frameBudget(h.maxFrame, dialogs, func(d *readv1.Dialog) int {
		return len(d.GetConv()) + len(d.GetName()) + len(d.GetAvatar()) + 48
	})
	var nextConv string
	if n := len(kept); n > 0 {
		nextConv = kept[n-1].GetConv()
	}
	h.reply(c, f.Seq, CmdDialogsResult, &gatewayv1.DialogsResult{
		Dialogs:  kept,
		HasMore:  truncated,
		NextConv: nextConv,
	})
	return nil
}
