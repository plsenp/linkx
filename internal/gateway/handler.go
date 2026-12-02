package gateway

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/plsenp/gwx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/plsenp/linkx/internal/deliver"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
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
	Revoke    = deliver.Revoke
)

// Revoker 撤回一条消息。
//
// 与 Sender 分开:撤回的入参不是 (conv, cmid, body) 而是 target_seq,而且
// 它的正文由服务端构造。塞进 Sender 会让实现方在两种语义之间分支,而分支
// 依据恰好是「客户端想干嘛」—— 那不该由客户端决定。
//
// 为 nil 时撤回命令返回 CodeInternal,收发生效但客户端撤不回(与 History /
// Exports 的约定一致)。
type Revoker interface {
	Revoke(ctx context.Context, m Revoke) (Result, error)
}

// Presence 是在线状态注册表:谁在线、在哪几个网关。
//
// 它不参与访问控制。注册/注销失败都不该影响连接本身 —— 在线状态缺失只让
// 推送找不到人,而消息仍然会通过 seq 落库、客户端重连后能拉到。反过来
// (Redis 抖动就拒绝认证)会一次性踢掉所有正在连接的客户端。
type Presence interface {
	Register(ctx context.Context, uid int64, sid string) error
	Unregister(ctx context.Context, uid int64, sid string) error
}

// History 读一段历史消息。
//
// 返回的 error 是 gRPC status:handler 靠它区分「拒绝」(PermissionDenied,
// 不重试)和「故障」(其余,可以重试)。把这两类压成同一个 error 会让一次
// 数据库抖动变成「你被踢出群了」。
type History interface {
	List(ctx context.Context, req *historyv1.ListRequest) (*historyv1.ListResponse, error)
}

// Reads 是已读位置与会话列表。
//
// 三个方法放在一个接口里而不是拆成三个:它们由同一个服务提供,一起装配、
// 一起缺失。拆开只会让 HandlerConfig 多两个 nil 判断,而"有已读上报但没有
// 会话列表"这种组合在部署上不存在。
type Reads interface {
	MarkRead(ctx context.Context, req *readv1.MarkReadRequest) (*readv1.MarkReadResponse, error)
	GetReads(ctx context.Context, req *readv1.GetReadsRequest) (*readv1.GetReadsResponse, error)
	ListDialogs(ctx context.Context, req *readv1.ListDialogsRequest) (*readv1.ListDialogsResponse, error)
}

// Exports 是冷读导出。
//
// 与 History 分开而不是塞进同一个接口:导出只在「热表翻到头且冷区有货」
// 时才用得上,只做热数据的部署不该被迫实现三个返回 Unimplemented 的方法。
type Exports interface {
	CreateExport(ctx context.Context, req *historyv1.CreateExportRequest) (*historyv1.CreateExportResponse, error)
	GetExport(ctx context.Context, req *historyv1.GetExportRequest) (*historyv1.GetExportResponse, error)
	RefreshExport(ctx context.Context, req *historyv1.RefreshExportRequest) (*historyv1.RefreshExportResponse, error)
}

// HandlerConfig 是 Handler 的依赖。
// StageObserver 观测上行帧处理的阶段耗时。接口放本包,不让埋点引入指标依赖。
// 阶段:send/revoke(下游 RPC)、total(单帧处理)。
type StageObserver interface {
	Observe(stage string, d time.Duration)
}

type HandlerConfig struct {
	Auth   Authenticator
	Sender Sender
	// Revoker 撤回消息。为 nil 时撤回命令返回 CodeInternal:网关照常收发,
	// 只是客户端撤不回。
	Revoker Revoker
	// Presence 为 nil 时跳过在线状态维护(只发不收的部署、或本地联调)。
	Presence Presence
	// History 为 nil 时历史查询返回 CodeInternal。缺了它网关仍然收发,
	// 只是客户端翻不了历史。
	History History
	// Exports 为 nil 时冷读命令返回 CodeInternal。它不影响热数据的历史
	// 查询 —— 没有对象存储的部署只是翻不到更早的部分。
	Exports Exports
	// Reads 为 nil 时三个已读命令返回 CodeInternal。缺了它网关照常收发,
	// 只是客户端的红点不会消、会话列表拉不到。
	Reads Reads
	// Convs 为 nil 时群管理命令返回 CodeInternal。缺了它网关照常收发,
	// 只是客户端建不了群 —— 与 Reads 同一档:功能缺口,不是可用性缺口。
	Convs Convs
	// Profiles 为 nil 时用户资料查询返回 CodeInternal。缺了它客户端只能
	// 显示 "uid:1001",其余功能不受影响。
	Profiles    Profiles
	SendTimeout time.Duration // 等待 seq 的上限,默认 5s
	// HistoryTimeout 是单次历史查询的上限,默认 5s。
	// 比 SendTimeout 宽松:它要打一次库,而且不在发消息的热路径上。
	HistoryTimeout time.Duration
	// ConvTimeout 是单次会话管理操作的上限,默认 5s。建群 + 事件投递是
	// 两段 PG 写,与历史查询同一档。
	ConvTimeout time.Duration
	// MaxPayload 是单帧 payload 上限,历史应答要按它截断。
	// 默认 64KB,与 codec 的默认值一致。
	MaxPayload int
	// MaxAuthed 是已认证连接的全局上限,0 = 不限。
	MaxAuthed int
	// MaxAuthedPerUID 是每个 uid 的已认证连接上限,0 = 不限,默认 8。
	// device 由客户端自报,同一 token 循环换 device 就能绕过 MaxUnauth;
	// 这个上限是那个缺口的主要兜底。
	MaxAuthedPerUID int
	// MaxAuthedPerIP 是每个来源 IP 的已认证连接上限,0 = 不限。
	// 注意 L4 代理是否保留源 IP 会改变这个值的实际含义。
	MaxAuthedPerIP int
	// Observer 观测上行 Send/Revoke 的阶段耗时;nil = 关闭。
	Observer StageObserver
	Logger   *slog.Logger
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
	revoker  Revoker
	presence Presence
	history  History
	exports  Exports
	reads    Reads
	convs    Convs
	profiles Profiles
	timeout  time.Duration
	histTmo  time.Duration
	convTmo  time.Duration
	maxFrame int
	log      *slog.Logger

	// 已认证连接配额。计数用一把锁保护:配额检查是认证路径上的一次性操作,
	// 不在消息热路径上,没必要为它上分片/原子组合。
	maxAuthed       int
	maxAuthedPerUID int
	maxAuthedPerIP  int
	quotaMu         sync.Mutex
	authedNow       int64
	uidCount        map[int64]int
	ipCount         map[string]int

	authed, sent, failed atomic.Int64
	quotaRejected        atomic.Int64
	// idleClosed 是因服务端读空闲超时被回收的连接数;slowPushFailed 是
	// 下行扇出失败的连接数累计。两者都必须可观测:空闲回收与慢消费者
	// 驱逐如果只发生在日志里,容量问题会表现为「用户说消息没收到」。
	idleClosed     atomic.Int64
	slowPushFailed atomic.Int64
	observer       StageObserver
}

// NewHandler 构造 Handler。ctx 应当在整个进程生命周期内有效:它被取消时,
// 所有在途的 Send 会立即返回,而不是等各自的超时。
func NewHandler(ctx context.Context, cfg HandlerConfig) *Handler {
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = 5 * time.Second
	}
	if cfg.HistoryTimeout <= 0 {
		cfg.HistoryTimeout = 5 * time.Second
	}
	if cfg.ConvTimeout <= 0 {
		cfg.ConvTimeout = 5 * time.Second
	}
	if cfg.MaxPayload <= 0 {
		cfg.MaxPayload = defaultMaxPayload
	}
	if cfg.MaxAuthedPerUID <= 0 {
		// 默认给多端设备留够余量,又不至于让一个 token 无限换 device。
		cfg.MaxAuthedPerUID = 8
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Handler{
		ctx:             ctx,
		auth:            cfg.Auth,
		sender:          cfg.Sender,
		revoker:         cfg.Revoker,
		presence:        cfg.Presence,
		history:         cfg.History,
		exports:         cfg.Exports,
		reads:           cfg.Reads,
		convs:           cfg.Convs,
		profiles:        cfg.Profiles,
		timeout:         cfg.SendTimeout,
		histTmo:         cfg.HistoryTimeout,
		convTmo:         cfg.ConvTimeout,
		maxFrame:        cfg.MaxPayload,
		observer:        cfg.Observer,
		log:             cfg.Logger,
		maxAuthed:       cfg.MaxAuthed,
		maxAuthedPerUID: cfg.MaxAuthedPerUID,
		maxAuthedPerIP:  cfg.MaxAuthedPerIP,
		uidCount:        make(map[int64]int),
		ipCount:         make(map[string]int),
	}
}

// Stats 返回累计计数,供监控采集。
func (h *Handler) Stats() (authed, sent, failed int64) {
	return h.authed.Load(), h.sent.Load(), h.failed.Load()
}

// ConnStats 返回当前已认证连接数与配额拒绝累计数,供监控采集。
func (h *Handler) ConnStats() (authedNow, rejected int64) {
	h.quotaMu.Lock()
	defer h.quotaMu.Unlock()
	return h.authedNow, h.quotaRejected.Load()
}

// admitAuthed 检查并登记一条已认证连接。拒绝时返回 error,gwx 会 Kick 该连接
// (OnAuthed 返回 error 的既定语义),且不会触发 OnDeauthed —— 所以计数只在
// 成功路径上增减。
func (h *Handler) admitAuthed(c gwx.Conn) error {
	uid := c.UID()
	ip := remoteIP(c.RemoteAddr())

	h.quotaMu.Lock()
	defer h.quotaMu.Unlock()
	if h.maxAuthed > 0 && h.authedNow >= int64(h.maxAuthed) {
		return fmt.Errorf("gateway: authed connections reached global limit %d", h.maxAuthed)
	}
	if h.maxAuthedPerUID > 0 && h.uidCount[uid] >= h.maxAuthedPerUID {
		return fmt.Errorf("gateway: uid %d reached per-uid limit %d", uid, h.maxAuthedPerUID)
	}
	if h.maxAuthedPerIP > 0 && h.ipCount[ip] >= h.maxAuthedPerIP {
		return fmt.Errorf("gateway: ip %s reached per-ip limit %d", ip, h.maxAuthedPerIP)
	}
	h.authedNow++
	h.uidCount[uid]++
	h.ipCount[ip]++
	return nil
}

// releaseAuthed 归还 admitAuthed 的记账。顶号场景下 gwx 先关闭旧连接
// (触发 OnDeauthed)再回调新连接的 OnAuthed,所以不会因为顶号误拒。
func (h *Handler) releaseAuthed(c gwx.Conn) {
	uid := c.UID()
	ip := remoteIP(c.RemoteAddr())

	h.quotaMu.Lock()
	defer h.quotaMu.Unlock()
	if h.authedNow > 0 {
		h.authedNow--
	}
	if n := h.uidCount[uid] - 1; n > 0 {
		h.uidCount[uid] = n
	} else {
		delete(h.uidCount, uid)
	}
	if n := h.ipCount[ip] - 1; n > 0 {
		h.ipCount[ip] = n
	} else {
		delete(h.ipCount, ip)
	}
}

// remoteIP 取来源 IP(去掉端口)。解析失败按整串分桶 —— 宁可把不同来源
// 合成一桶(可能误拒),也不要把同一来源拆成多桶(绕过配额)。
func remoteIP(addr string) string {
	if addr == "" {
		return ""
	}
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return addr
	}
	return host
}

func (h *Handler) OnConnect(c gwx.Conn) error {
	h.log.Debug("connect", "id", c.ID(), "sid", sidOf(c), "remote", c.RemoteAddr())
	return nil
}

func (h *Handler) OnAuthed(c gwx.Conn) error {
	if err := h.admitAuthed(c); err != nil {
		h.quotaRejected.Add(1)
		h.log.Warn("authed connection rejected by quota",
			"uid", c.UID(), "device", c.Device(), "remote", c.RemoteAddr(), "err", err)
		return err
	}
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
	h.releaseAuthed(c)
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

	// 读空闲超时是可观测的第三道回收(前两道是 FIN/RST 与 TCP keepalive):
	// 单独计数,而不是和「客户端正常关闭」混在一个 OnClose 总数里 ——
	// 否则容量排查时分不清「用户走了」和「我们把他踢了」。
	if errors.Is(cause, os.ErrDeadlineExceeded) {
		h.idleClosed.Add(1)
	}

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
	case CmdRevoke:
		return h.handleRevoke(c, f)
	case CmdHistory:
		return h.handleHistory(c, f)
	case CmdExportCreate:
		return h.handleExportCreate(c, f)
	case CmdExportGet:
		return h.handleExportGet(c, f)
	case CmdRead:
		return h.handleRead(c, f)
	case CmdReadQuery:
		return h.handleReadQuery(c, f)
	case CmdDialogs:
		return h.handleDialogs(c, f)
	case CmdConvOp:
		return h.handleConvOp(c, f)
	case CmdConvMembers:
		return h.handleConvMembers(c, f)
	case CmdProfiles:
		return h.handleProfiles(c, f)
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
	// device 在认证之前归一化:认证服务要看到最终值(它会拿它做「同一 token
	// 是否在多端使用」的判断),而 Bind 用的也是同一个字符串。两处各算一遍
	// 默认值迟早会分叉。
	if req.Device == "" {
		req.Device = "unknown"
	}
	uid, err := h.auth.Authenticate(h.ctx, req.Token, req.Device)
	if err != nil {
		// 不断连:允许客户端换 token 重试,也避免把"密码错误"变成断线风暴。
		// reaper 的 AuthTimeout 负责兜住一直不认证的连接。
		h.log.Info("auth rejected", "sid", sidOf(c), "remote", c.RemoteAddr())
		h.replyError(c, f.Seq, CodeAuthFailed, "invalid token")
		return nil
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

	start := time.Now()
	if h.observer != nil {
		defer func() { h.observer.Observe("total", time.Since(start)) }()
	}
	ctx, cancel := context.WithTimeout(h.ctx, h.timeout)
	defer cancel()
	sendStart := time.Now()
	res, err := h.sender.Send(ctx, Outbound{
		Conv:   req.Conv,
		Sender: strconv.FormatInt(c.UID(), 10),
		Device: c.Device(),
		Cmid:   req.Cmid,
		Body:   req.Body,
	})
	if h.observer != nil {
		h.observer.Observe("send", time.Since(sendStart))
	}
	if err != nil {
		h.failed.Add(1)
		// 错误语义二分,决定「保持连接」还是「断连」:
		//
		//   - 确定未写(raw 里没有这条):FailedPrecondition / InvalidArgument。
		//     回 RETRY 错误帧,连接保持 —— 校验组件抖一下、一条畸形记录都不该
		//     把整条连接打断,否则 PG 抖动会放大成所有在途连接的重连风暴。
		//   - 可能已写(produce 成功但等 seq 超时等):回 TIMEOUT 并断连。
		//     继续处理后续帧会让客户端看到的确认顺序与实际 seq 顺序错位;
		//     客户端重连后重发同一条,靠 cmid 去重拿回原 seq。
		switch status.Code(err) {
		case codes.FailedPrecondition, codes.InvalidArgument:
			h.replyError(c, f.Seq, CodeRetry, "record not written, retry is safe")
			return nil
		}
		code := CodeTimeout
		if errors.Is(err, context.Canceled) {
			code = CodeInternal // 进程在关闭,不要诱导客户端立刻重试
		}
		h.replyError(c, f.Seq, code, "sequence not assigned")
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

// handleRevoke 撤回一条消息。
//
// 与 handleSend 有一处刻意的不同:**失败不断连接**。
//
// handleSend 在等不到 seq 时返回 error 让核心排空关闭,因为那条记录的
// 状态不可知,继续处理后续帧会让客户端看到的确认顺序与实际 seq 顺序错位。
// 撤回不会:它失败了就是没成,同 cmid 重发会命中去重拿回第一次的 seq,
// 客户端不会因为「上一条撤回不知道成没成」而对后续消息的 ack 产生误判。
// 为一次越权撤回或一次超时踢掉一条连接,代价远大于收益。
func (h *Handler) handleRevoke(c gwx.Conn, f *gwx.Frame) error {
	if h.revoker == nil {
		h.replyError(c, f.Seq, CodeInternal, "revoke is not available on this gateway")
		return nil
	}
	var req gatewayv1.RevokeRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed revoke payload")
		return nil
	}
	if req.Conv == "" || req.Cmid == "" {
		h.replyError(c, f.Seq, CodeBadRequest, "conv and cmid are required")
		return nil
	}
	if req.TargetSeq <= 0 {
		h.replyError(c, f.Seq, CodeBadRequest, "target_seq must be positive")
		return nil
	}

	start := time.Now()
	if h.observer != nil {
		defer func() { h.observer.Observe("total", time.Since(start)) }()
	}
	ctx, cancel := context.WithTimeout(h.ctx, h.timeout)
	defer cancel()
	revokeStart := time.Now()
	res, err := h.revoker.Revoke(ctx, Revoke{
		Conv:   req.Conv,
		Sender: strconv.FormatInt(c.UID(), 10),
		Device: c.Device(),
		Cmid:   req.Cmid,
		// 客户端只提供目标。归属、窗口、正文全在下游判定与构造。
		TargetSeq: req.TargetSeq,
	})
	if h.observer != nil {
		h.observer.Observe("revoke", time.Since(revokeStart))
	}
	if err != nil {
		h.failed.Add(1)
		// 含「目标还没落库」:退避后原样重发是安全的,所以用 TIMEOUT
		// (它的语义就是「可以重发」),不用 INTERNAL。
		h.replyError(c, f.Seq, CodeTimeout, "revoke not sequenced")
		return nil
	}
	if res.Invalid {
		h.replyError(c, f.Seq, CodeBadRequest, "record rejected by sequencer")
		return nil
	}
	if res.Busi != nil {
		h.replyError(c, f.Seq, gatewayv1.ErrorCode(res.Busi.Code), res.Busi.Msg)
		return nil
	}
	h.sent.Add(1)
	h.reply(c, f.Seq, CmdRevokeAck, &gatewayv1.RevokeAck{
		Cmid: req.Cmid,
		Seq:  res.Seq,
		Dup:  res.Dup,
	})
	return nil
}

// historyFrameReserve 是从帧预算里留出来的余量:帧头(11B)、HistoryResult
// 自身的外层包装、has_more 字段。留 1KB 是为了不必逐字节算准 —— 截断宁早
// 不晚,少给一条的代价是客户端多翻一页。
const historyFrameReserve = 1024

// handleHistory 把历史查询转给 HistoryService,并按帧大小截断应答。
func (h *Handler) handleHistory(c gwx.Conn, f *gwx.Frame) error {
	if h.history == nil {
		h.replyError(c, f.Seq, CodeInternal, "history is not available on this gateway")
		return nil
	}
	var req gatewayv1.HistoryRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed history payload")
		return nil
	}
	if req.Conv == "" {
		h.replyError(c, f.Seq, CodeBadRequest, "conv is required")
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()
	resp, err := h.history.List(ctx, &historyv1.ListRequest{
		// uid 取自连接,不接受客户端自报:历史是用户数据,自报等于没有权限。
		Uid:       c.UID(),
		Conv:      req.Conv,
		Direction: req.Direction,
		Seq:       req.Seq,
		Limit:     req.Limit,
	})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "history query failed", "conv", req.Conv, "uid", c.UID())
		return nil
	}

	keepLatest := req.GetDirection() != historyv1.Direction_DIRECTION_FORWARD
	msgs, truncated := h.clipHistory(resp.GetMsgs(), keepLatest)
	if len(msgs) == 0 && len(resp.GetMsgs()) > 0 {
		// 单条消息就撑满了整帧。这种数据本身是异常的(ingress 侧也拦
		// MaxPayload),但不能返回空页 —— 客户端会拿同一个锚点无限重试。
		h.log.Error("history message exceeds frame budget",
			"conv", req.Conv, "seq", resp.GetMsgs()[0].GetSeq(),
			"size", len(resp.GetMsgs()[0].GetBody()), "max", h.maxFrame)
		h.replyError(c, f.Seq, CodeInternal, "history message too large to deliver")
		return nil
	}

	h.reply(c, f.Seq, CmdHistoryResult, &gatewayv1.HistoryResult{
		Msgs: msgs,
		// 服务端还有下一批,或者这一批被帧上限截断了 —— 对客户端来说都是
		// 「继续翻」。区分这两者只会让它多一个不需要处理的分支。
		HasMore: resp.GetHasMore() || truncated,
		// older / gap_in_cold 原样透传。网关不解释它们:判定在 HistoryService
		// 里做,那里才知道冷索引的状态。
		Older:     resp.GetOlder(),
		GapInCold: resp.GetGapInCold(),
	})
	return nil
}

// handleExportCreate 建一个冷读导出任务。
func (h *Handler) handleExportCreate(c gwx.Conn, f *gwx.Frame) error {
	if h.exports == nil {
		h.replyError(c, f.Seq, CodeInternal, "cold export is not available on this gateway")
		return nil
	}
	var req gatewayv1.ExportCreateRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed export payload")
		return nil
	}
	if req.Conv == "" {
		h.replyError(c, f.Seq, CodeBadRequest, "conv is required")
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()
	resp, err := h.exports.CreateExport(ctx, &historyv1.CreateExportRequest{
		// uid 取自连接。导出的是整个会话的历史,自报 uid 等于没有权限。
		Uid:       c.UID(),
		Conv:      req.Conv,
		Direction: req.Direction,
		Seq:       req.Seq,
		Limit:     req.Limit,
	})
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "create export failed", "conv", req.Conv, "uid", c.UID())
		return nil
	}
	h.reply(c, f.Seq, CmdExportCreateResult, &gatewayv1.ExportCreateResult{Task: resp.GetTask()})
	return nil
}

// handleExportGet 查任务状态,或重签下载令牌。
func (h *Handler) handleExportGet(c gwx.Conn, f *gwx.Frame) error {
	if h.exports == nil {
		h.replyError(c, f.Seq, CodeInternal, "cold export is not available on this gateway")
		return nil
	}
	var req gatewayv1.ExportGetRequest
	if err := proto.Unmarshal(f.Payload, &req); err != nil {
		h.replyError(c, f.Seq, CodeBadRequest, "malformed export payload")
		return nil
	}
	if req.TaskId == "" {
		h.replyError(c, f.Seq, CodeBadRequest, "task_id is required")
		return nil
	}

	ctx, cancel := context.WithTimeout(h.ctx, h.histTmo)
	defer cancel()

	var (
		task *historyv1.ExportTask
		err  error
	)
	if req.GetRefresh() {
		var resp *historyv1.RefreshExportResponse
		resp, err = h.exports.RefreshExport(ctx, &historyv1.RefreshExportRequest{
			Uid: c.UID(), TaskId: req.GetTaskId(),
		})
		if resp != nil {
			task = resp.GetTask()
		}
	} else {
		var resp *historyv1.GetExportResponse
		resp, err = h.exports.GetExport(ctx, &historyv1.GetExportRequest{
			Uid: c.UID(), TaskId: req.GetTaskId(),
		})
		if resp != nil {
			task = resp.GetTask()
		}
	}
	if err != nil {
		h.replyGRPCError(c, f.Seq, err, "load export failed", "task", req.GetTaskId(), "uid", c.UID())
		return nil
	}
	h.reply(c, f.Seq, CmdExportGetResult, &gatewayv1.ExportGetResult{Task: task})
	return nil
}

// replyGRPCError 把下游的 gRPC status 翻成协议错误码。
//
// 四类分开是因为客户端的动作不同:FORBIDDEN 不要重试,NOT_FOUND 要重建,
// BAD_REQUEST 要改参数,INTERNAL 可以退避重试。压成一个码会让客户端只能
// 一律重试,而重试一个越权请求永远不会成功。
func (h *Handler) replyGRPCError(c gwx.Conn, seq uint32, err error, msg string, kv ...any) {
	code := CodeInternal
	switch status.Code(err) {
	case codes.PermissionDenied:
		// 拒绝不是故障:不打 Warn,否则一个越权扫描的脚本就能把日志写满。
		code = CodeForbidden
	case codes.NotFound:
		code = CodeNotFound
	case codes.InvalidArgument:
		code = CodeBadRequest
	case codes.Unauthenticated:
		code = CodeUnauthed
	// 状态冲突与资源已存在是「用户能理解并会重试的拒绝」,不是故障。
	// 落到 INTERNAL 会提示客户端「退避后重试」,而重试一个「群主不能退群」
	// 永远不会成功 —— 必须与真正的下游故障分开。
	case codes.FailedPrecondition:
		code = CodePrecondition
	case codes.AlreadyExists:
		code = CodeAlreadyExists
	case codes.Unimplemented:
		h.log.Warn("downstream unimplemented", append([]any{"msg", msg, "err", err}, kv...)...)
	default:
		h.log.Warn(msg, append([]any{"err", err}, kv...)...)
	}
	h.replyError(c, seq, code, msg)
}

// clipHistory 按帧预算截断。
//
// 逐条累加估算大小,而不是交给 codec.Encode 去报错:编码失败发生在 reply
// 内部,那时没有任何优雅降级的余地,只能整帧丢弃,客户端看到的是一个超时。
//
// 每条消息的固定开销(seq/sender/ts 三个 varint、kind、各字段 tag)按 48
// 字节估,比实际偏大。截断宁早不晚。
//
// **砍哪一头取决于翻页方向。** 客户端拿到一页后会用「这一页里最小的 seq」
// 继续往回翻(BACKWARD),所以必须保留最新的那几条、砍掉更早的:反过来砍的话,
// 被砍掉的那几条 seq 比客户端手里的最小值还小,再也不会被请求到。FORWARD
// 则相反,客户端往后翻,要保留最小的、砍掉更大的。
func (h *Handler) clipHistory(msgs []*historyv1.Message, keepLatest bool) ([]*historyv1.Message, bool) {
	budget := h.maxFrame - historyFrameReserve
	cost := func(m *historyv1.Message) int {
		return len(m.GetBody()) + len(m.GetKind()) + 48
	}

	if keepLatest {
		used := 0
		for i := len(msgs) - 1; i >= 0; i-- {
			used += cost(msgs[i])
			if used > budget {
				return msgs[i+1:], true
			}
		}
		return msgs, false
	}

	used := 0
	for i, m := range msgs {
		used += cost(m)
		if used > budget {
			return msgs[:i], true
		}
	}
	return msgs, false
}

// frameBudget 按帧预算截断一组响应条目。
//
// 与 clipHistory 同一思路:逐条累加估算大小,不交给 codec 去报错 —— 编码
// 失败发生在 reply 内部,那时没有优雅降级的余地,只能整帧丢弃,客户端看到
// 的是一个超时。cost 由调用方给(每条固定开销 + 变长字段长度)。
//
// 返回截断后的切片和「是否还有下一页」。调用方负责用 kept 的最后一条填
// 游标 —— 游标必须是 kept 里真实存在的条目,否则下一页会从错误的位置开始。
func frameBudget[T any](maxFrame int, items []T, cost func(T) int) ([]T, bool) {
	budget := maxFrame - historyFrameReserve
	used := 0
	for i, it := range items {
		used += cost(it)
		if used > budget {
			return items[:i], true
		}
	}
	return items, false
}

func (h *Handler) reply(c gwx.Conn, seq uint32, cmd uint16, m proto.Message) {
	var payload []byte
	if m != nil {
		payload = encode(m)
		if payload == nil {
			// 编码失败(几乎只能是超限或内存)绝不能发空帧:客户端解析失败
			// 后只会干等,服务端却没有任何信号。降级成错误帧并计数。
			h.failed.Add(1)
			h.log.Warn("encode reply failed, falling back to error frame",
				"cmd", cmd, "sid", sidOf(c))
			payload = encode(&gatewayv1.Error{Code: CodeInternal, Msg: "encode reply failed"})
			cmd = CmdError
		}
	}
	if err := c.Send(&gwx.Frame{Cmd: cmd, Seq: seq, Payload: payload}); err != nil {
		// 下行是尽力而为:上行已经处理完,帧丢了由客户端超时重发兜底。
		// 但超帧上限是确定性失败,必须计数并 Warn —— 否则「客户端永远收不到」
		// 没有任何可观测信号。
		h.failed.Add(1)
		h.log.Warn("send frame failed", "cmd", cmd, "sid", sidOf(c), "err", err)
	}
}

func (h *Handler) replyError(c gwx.Conn, seq uint32, code gatewayv1.ErrorCode, msg string) {
	h.reply(c, seq, CmdError, &gatewayv1.Error{Code: code, Msg: msg})
}
