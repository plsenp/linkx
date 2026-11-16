package gateway

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/plsenp/gwx"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/deliver"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// sidOf 把 128 位会话 ID 转成十六进制串,只用于日志关联。
func sidOf(c gwx.Conn) string {
	id := c.SessionID()
	return hex.EncodeToString(id[:])
}

// Sender 把一条上行消息交给 ingress 并等待 seq。
//
// 返回 (Result, nil) 表示 sequencer 已经给出确定的 seq;返回 error 表示
// 无法确定这条记录是否已被分配 seq(超时、produce 失败、下游不可用)。
// 后者不能当成"失败"处理:它可能已经成功,客户端重发会命中去重。
type Sender interface {
	Send(ctx context.Context, m Outbound) (Result, error)
}

// Outbound / Result / BusiError 是投递层的公共数据结构,定义在 deliver 包。
// 这里保留别名,让 gateway 的调用方不必多 import 一个包。
type (
	Outbound  = deliver.Outbound
	Result    = deliver.Result
	BusiError = deliver.BusiError
)

// Presence 是在线状态注册表:谁在线、在哪几个网关。
//
// 它不参与访问控制。注册/注销失败都不该影响连接本身 —— 在线状态缺失只让
// 推送找不到人,而消息仍然会通过 seq 落库、客户端重连后能拉到。反过来
// (Redis 抖动就拒绝认证)会一次性踢掉所有正在连接的客户端。
type Presence interface {
	Register(ctx context.Context, uid int64, sid string) error
	Unregister(ctx context.Context, uid int64, sid string) error
}

// HandlerConfig 是 Handler 的依赖。
type HandlerConfig struct {
	Auth   Authenticator
	Sender Sender
	// Presence 为 nil 时跳过在线状态维护(只发不收的部署、或本地联调)。
	Presence    Presence
	SendTimeout time.Duration // 等待 seq 的上限,默认 5s
	Logger      *slog.Logger
}

// Handler 实现 gwx.Handler 的上行链路。
//
// 认证走 gwx 的 Bind:它负责同 uid 同 device 的顶号、Registry 登记、
// OnAuthed 链,以及 reaper 的鉴权超时。这里不重复实现。
type Handler struct {
	gwx.BaseHandler

	ctx      context.Context // 进程级,Send 的父 ctx
	auth     Authenticator
	sender   Sender
	presence Presence
	timeout  time.Duration
	log      *slog.Logger

	authed, sent, failed atomic.Int64
}

// NewHandler 构造 Handler。ctx 应当在整个进程生命周期内有效:它被取消时,
// 所有在途的 Send 会立即返回,而不是等各自的超时。
func NewHandler(ctx context.Context, cfg HandlerConfig) *Handler {
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = 5 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Handler{
		ctx:      ctx,
		auth:     cfg.Auth,
		sender:   cfg.Sender,
		presence: cfg.Presence,
		timeout:  cfg.SendTimeout,
		log:      cfg.Logger,
	}
}

// Stats 返回累计计数,供监控采集。
func (h *Handler) Stats() (authed, sent, failed int64) {
	return h.authed.Load(), h.sent.Load(), h.failed.Load()
}

func (h *Handler) OnConnect(c gwx.Conn) error {
	h.log.Debug("connect", "id", c.ID(), "sid", sidOf(c), "remote", c.RemoteAddr())
	return nil
}

func (h *Handler) OnAuthed(c gwx.Conn) error {
	h.authed.Add(1)
	uid, sid := c.UID(), sidOf(c)
	h.log.Info("authed", "uid", uid, "device", c.Device(), "sid", sid)

	// 注册失败也放行。在线状态是推送路由的索引,不是访问控制:Redis 抖动时
	// 把用户挡在门外,比「推送暂时找不到他、消息仍在 seq 里」严重得多。
	// 实现方会把失败的条目留着,由续期循环补写。
	if h.presence != nil {
		if err := h.presence.Register(h.ctx, uid, sid); err != nil {
			h.log.Warn("presence register failed, connection stays", "uid", uid, "sid", sid, "err", err)
		}
	}
	return nil
}

func (h *Handler) OnDeauthed(c gwx.Conn) {
	h.log.Info("deauthed", "uid", c.UID(), "sid", sidOf(c))
}

// OnClose 注销在线状态。
//
// 注销放在 OnClose 而不是 OnDeauthed:OnDeauthed 只表示身份被撤销,连接
// 可能还在(它还会收到帧)。只有 OnClose 才是「这条连接不再存在」。
//
// ctx 用 Background 而不是 h.ctx:优雅关停时 h.ctx 已经取消,而那一刻恰恰
// 是最需要把 Redis 删干净的时候(否则全靠 TTL 兜底,进程重启后一段时间内
// 推送还会往一个已经不存在的连接上打)。
func (h *Handler) OnClose(c gwx.Conn, cause error) {
	uid, sid := c.UID(), sidOf(c)
	h.log.Info("close", "uid", uid, "sid", sid, "cause", cause)

	// uid == 0 是从未认证的连接:它从来没注册过,不必打一次 Redis。
	if h.presence != nil && uid > 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := h.presence.Unregister(ctx, uid, sid); err != nil {
			h.log.Warn("presence unregister failed, ttl will clean up", "uid", uid, "sid", sid, "err", err)
		}
	}
}

func (h *Handler) OnMessage(c gwx.Conn, f *gwx.Frame) error {
	if c.UID() == 0 {
		return h.handleUnauthed(c, f)
	}
	switch f.Cmd {
	case CmdSend:
		return h.handleSend(c, f)
	case CmdPing:
		h.reply(c, f.Seq, CmdPong, nil)
		return nil
	case CmdAuth:
		h.replyError(c, f.Seq, CodeBadRequest, "already authenticated")
		return nil
	default:
		h.replyError(c, f.Seq, CodeBadRequest, "unknown command")
		return nil
	}
}

func (h *Handler) handleUnauthed(c gwx.Conn, f *gwx.Frame) error {
	if f.Cmd != CmdAuth {
		// 不断连:客户端可能把 Auth 排在别的帧后面,或者先发了个探活。
		h.replyError(c, f.Seq, CodeUnauthed, "authenticate first")
		return nil
	}
	var req gatewayv1.AuthRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed auth payload")
		return nil
	}
	// 版本先验:不兼容的客户端无论 token 对不对都不能用,没必要白做一次认证。
	if v := protoVersion(req.Proto); v > maxProtocolVersion {
		h.log.Warn("unsupported protocol version",
			"client_proto", v, "max", maxProtocolVersion, "sid", sidOf(c))
		h.replyError(c, f.Seq, CodeUnsupportedProto,
			fmt.Sprintf("protocol version %d not supported (max %d)", v, maxProtocolVersion))
		return nil
	}
	uid, err := h.auth.Authenticate(h.ctx, req.Token)
	if err != nil {
		// 不断连:允许客户端换 token 重试,也避免把"密码错误"变成断线风暴。
		// reaper 的 AuthTimeout 负责兜住一直不认证的连接。
		h.log.Info("auth rejected", "sid", sidOf(c), "remote", c.RemoteAddr())
		h.replyError(c, f.Seq, CodeAuthFailed, "invalid token")
		return nil
	}
	if req.Device == "" {
		req.Device = "unknown"
	}
	if err := c.Bind(uid, req.Device); err != nil {
		// Bind 失败时会话已被踢(拒绝原因在 Kick reason 里),不能再 Send。
		h.log.Warn("bind failed", "uid", uid, "sid", sidOf(c), "err", err)
		return nil
	}
	// 回 uid 让客户端确认自己以什么身份在线(顶号/多端场景下这一点很关键)。
	h.reply(c, f.Seq, CmdAuthOK, &gatewayv1.AuthOK{Uid: uid})
	return nil
}

func (h *Handler) handleSend(c gwx.Conn, f *gwx.Frame) error {
	var req gatewayv1.SendRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed send payload")
		return nil
	}
	if req.Conv == "" || req.Cmid == "" {
		h.replyError(c, f.Seq, CodeBadRequest, "conv and cmid are required")
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.timeout)
	defer cancel()
	res, err := h.sender.Send(ctx, Outbound{
		Conv:   req.Conv,
		Sender: strconv.FormatInt(c.UID(), 10),
		Device: c.Device(),
		Cmid:   req.Cmid,
		Body:   req.Body,
	})
	if err != nil {
		h.failed.Add(1)
		code := CodeTimeout
		if errors.Is(err, context.Canceled) {
			code = CodeInternal // 进程在关闭,不要诱导客户端立刻重试
		}
		h.replyError(c, f.Seq, code, "sequence not assigned")
		// 必须返回 error 让核心排空关闭:这条记录可能已经进了 raw,
		// 继续处理后续帧会让客户端看到的确认顺序与实际 seq 顺序错位。
		// 客户端重连后重发同一条,会命中去重拿回原 seq。
		return fmt.Errorf("send conv=%s cmid=%s: %w", req.Conv, req.Cmid, err)
	}
	if res.Invalid {
		// sequencer 明确拒绝,说明记录畸形。这不是连接级错误,回错误帧即可。
		h.replyError(c, f.Seq, CodeBadRequest, "record rejected by sequencer")
		return nil
	}
	if res.Busi != nil {
		// 业务拒绝:确定没被接收,不要重试,也不需要断开连接。
		h.replyError(c, f.Seq, gatewayv1.ErrorCode(res.Busi.Code), res.Busi.Msg)
		return nil
	}
	h.sent.Add(1)
	h.reply(c, f.Seq, CmdSendAck, &gatewayv1.SendAck{Cmid: req.Cmid, Seq: res.Seq, Dup: res.Dup})
	return nil
}

func (h *Handler) reply(c gwx.Conn, seq uint32, cmd uint16, m proto.Message) {
	var payload []byte
	if m != nil {
		payload = encode(m)
	}
	if err := c.Send(&gwx.Frame{Cmd: cmd, Seq: seq, Payload: payload}); err != nil {
		// 下行是尽力而为:上行已经处理完,帧丢了由客户端超时重发兜底。
		h.log.Debug("send frame failed", "cmd", cmd, "sid", sidOf(c), "err", err)
	}
}

func (h *Handler) replyError(c gwx.Conn, seq uint32, code gatewayv1.ErrorCode, msg string) {
	h.reply(c, seq, CmdError, &gatewayv1.Error{Code: code, Msg: msg})
}
