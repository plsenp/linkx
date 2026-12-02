package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/transport/codec"
	"github.com/plsenp/gwx/transport/mux"
	"github.com/plsenp/gwx/transport/std"
	"github.com/plsenp/gwx/transport/wsstream"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// Config 是接入层的装配参数。Auth 与 Sender 是必填的业务依赖,
// 其余为零值时取下面的默认值。
type Config struct {
	Listen string
	Auth   Authenticator
	Sender Sender
	// Revoker 撤回消息。为 nil 时客户端撤不回(收到 CodeInternal),
	// 收发消息不受影响。
	Revoker Revoker
	// Presence 维护「谁在线、在哪个网关」。为 nil 时网关不参与在线状态,
	// 推送方就找不到这个实例上的连接 —— 只发不收的部署可以留空。
	Presence Presence
	// History 提供历史查询。为 nil 时客户端拉历史会收到 CodeInternal:
	// 网关照样收发消息,只是翻不了历史。
	History History
	// Exports 提供冷读导出。为 nil 时导出命令返回 CodeInternal,而热数据
	// 的历史查询不受影响 —— 没有对象存储的部署只是翻不到更早的部分。
	Exports Exports
	// Reads 提供已读位置与会话列表。为 nil 时三个相关命令返回 CodeInternal:
	// 收发与历史都正常,只是客户端的红点消不掉。
	Reads Reads
	// Convs 提供会话管理(建群/加人/退群/解散)。为 nil 时群管理命令返回
	// CodeInternal:收发不受影响,只是客户端建不了群。
	Convs Convs
	// Profiles 提供用户资料投影(昵称/头像)。为 nil 时资料查询返回
	// CodeInternal,客户端只能显示 uid。
	Profiles Profiles

	MaxPayload     int           // 单帧 payload 上限,默认 64KB
	SendTimeout    time.Duration // 等待 seq 的上限,默认 5s
	HistoryTimeout time.Duration // 历史查询的上限,默认 5s
	ConvTimeout    time.Duration // 会话管理操作的上限,默认 5s
	AuthTimeout    time.Duration // 接入后必须完成认证的时限,默认 10s
	MaxUnauth      int           // 全进程未认证连接上限,默认 10000
	MaxUnauthPerIP int           // 每 IP 未认证连接上限,默认 200
	// MaxAuthed / MaxAuthedPerUID / MaxAuthedPerIP 是**已认证**连接的配额。
	// MaxUnauth 只覆盖认证前的窗口:拿到有效 token 后循环换 device 就能无限
	// 建连,所以认证后还需要这三道闸。0 = 不限;MaxAuthedPerUID 默认 8。
	MaxAuthed       int
	MaxAuthedPerUID int
	MaxAuthedPerIP  int
	// Observer 观测上行帧处理的阶段耗时(send/revoke/total);nil = 关闭。
	Observer StageObserver
	// TLS 非 nil 时**整条监听链路强制 TLS**:监听器被 tls.NewListener 包装,
	// 解密后的字节流才交给 mux 做帧/WS 分流。所以配了它之后客户端只能用
	// tls:// 或 wss://,明文连接在握手阶段就失败 —— 这正是生产要的:
	// token 不能明文过网。开发联调不配即可。
	//
	// 不做「同端口同时收明文与 TLS」:mux 支持(它按首字节分流),但那样
	// 「服务端支持 TLS」就退化成「客户端自觉用 TLS」,一个误配置的客户端
	// 会静默降级。要灰度就另起一个实例,别在同一个端口上留明文入口。
	TLS *tls.Config
	// TLSHandshakeTimeout 是单连接握手上限,默认 10s。
	TLSHandshakeTimeout time.Duration
	// IdleTimeout 是已认证连接的服务端读空闲超时,默认 120s。
	//
	// 死连接的回收有三道:客户端进程被杀走 FIN/RST(立刻 EOF)、NAT 黑洞靠
	// TCP keepalive(Go accept 默认开,分钟级)、以及这个读空闲超时。
	// 前两道都不归我们控制,读空闲超时是可配置、可观测的那一道 ——
	// 分钟级的 keepalive 对「用户手机进电梯」这种场景还是太长。
	// gwx 的 reaper 只覆盖认证前窗口,已认证连接靠 std.WithIdleTimeout。
	IdleTimeout time.Duration
	Logger      *slog.Logger
}

// defaultMaxPayload 是单帧 payload 的默认上限,也是 codec 与下行推送服务
// 共用的那一份定义 —— 两边不一致会让"能发出去"和"能推回来"变成两个不同的
// 数字,排查起来毫无线索。
const defaultMaxPayload = 64 << 10

func (c *Config) setDefaults() {
	if c.Listen == "" {
		c.Listen = ":8080"
	}
	if c.MaxPayload <= 0 {
		c.MaxPayload = defaultMaxPayload
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = 5 * time.Second
	}
	if c.HistoryTimeout <= 0 {
		c.HistoryTimeout = 5 * time.Second
	}
	if c.AuthTimeout <= 0 {
		c.AuthTimeout = 10 * time.Second
	}
	if c.MaxUnauth <= 0 {
		c.MaxUnauth = 10_000
	}
	if c.MaxUnauthPerIP <= 0 {
		c.MaxUnauthPerIP = 200
	}
	if c.MaxAuthedPerUID <= 0 {
		c.MaxAuthedPerUID = 8
	}
	if c.TLSHandshakeTimeout <= 0 {
		c.TLSHandshakeTimeout = 10 * time.Second
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = 120 * time.Second
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Server 把 gwx 的传输栈、编解码与 Handler 组装成一个可运行的接入层。
//
// 协议栈:
//
//	std(单端口监听) → mux(按首字节嗅探) → wsstream(WS 握手,可选) → LengthField 分帧
//
// 裸 TCP 帧与 WebSocket 共用同一个端口和同一套 Frame 语义:前者首字节是长度字段,
// 后者走 HTTP Upgrade,由 mux 分流。配了 TLS 时 tls.NewListener 包在最外层,
// 解密后的流才进入上面这条链路 —— 所以 wss 与「TLS 上的裸帧」也共用这个端口。
type Server struct {
	h          *Handler
	srv        *gwx.Server
	log        *slog.Logger
	maxPayload int
	addr       net.Addr
}

func New(ctx context.Context, cfg Config) (*Server, error) {
	if cfg.Auth == nil {
		return nil, errors.New("gateway: Auth is required")
	}
	if cfg.Sender == nil {
		return nil, errors.New("gateway: Sender is required")
	}
	cfg.setDefaults()

	cd, err := codec.NewLengthField(codec.LengthFieldConfig{
		MaxPayload: cfg.MaxPayload,
		CmdSize:    1, // Cmd 上限 255,够用且省一个字节
		SeqSize:    4, // 连接内请求关联号;2 字节会在高 QPS 下绕得过快
	})
	if err != nil {
		return nil, fmt.Errorf("gateway: build codec: %w", err)
	}

	tr := std.New(cfg.Listen, transportOptions(cfg)...)
	// 在这里就把端口占住:起不来要在 New 里报错,而不是等 Serve 才暴露。
	// 顺带让 Addr() 在 Listen 为 :0 时能给出真实端口(测试与注册用)。
	if err := tr.Listen(); err != nil {
		return nil, fmt.Errorf("gateway: listen %s: %w", cfg.Listen, err)
	}

	h := NewHandler(ctx, HandlerConfig{
		Auth:            cfg.Auth,
		Sender:          cfg.Sender,
		Revoker:         cfg.Revoker,
		Presence:        cfg.Presence,
		History:         cfg.History,
		Exports:         cfg.Exports,
		Reads:           cfg.Reads,
		Convs:           cfg.Convs,
		Profiles:        cfg.Profiles,
		SendTimeout:     cfg.SendTimeout,
		HistoryTimeout:  cfg.HistoryTimeout,
		ConvTimeout:     cfg.ConvTimeout,
		MaxPayload:      cfg.MaxPayload,
		MaxAuthed:       cfg.MaxAuthed,
		MaxAuthedPerUID: cfg.MaxAuthedPerUID,
		MaxAuthedPerIP:  cfg.MaxAuthedPerIP,
		Observer:        cfg.Observer,
		Logger:          cfg.Logger,
	})

	opts := append([]gwx.Option{gwx.WithTransport(tr, cd)}, serverOptions(h, cfg)...)
	srv, err := gwx.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("gateway: build server: %w", err)
	}

	return &Server{h: h, srv: srv, log: cfg.Logger, maxPayload: cfg.MaxPayload, addr: tr.Addr()}, nil
}

// transportOptions 是 std 引擎的装配项。
//
// TLS 必须在 ConnUpgrade **之前**:std 用 tls.NewListener 包监听器,accept
// 拿到的就是 *tls.Conn,首次 Read 触发握手。mux 读首字节时读的是解密流,
// 所以它看到的是帧长度(0x00)或 'G'(GET),不需要认识 TLS —— mux 里那条
// 0x16 分支只在「明文端口上还要接 TLS」时才会用到,本部署不用。
func transportOptions(cfg Config) []std.Option {
	opts := []std.Option{
		std.WithConnUpgrade(mux.Handler(mux.Config{
			WS: wsstream.UpgradeConn,
		})),
		// 读空闲超时:每次读前刷新 deadline,超时即关连接(原因
		// os.ErrDeadlineExceeded),走 OnClose 注销 presence。
		// 0 在 gwx 里表示不设,这里 setDefaults 保证 >0。
		std.WithIdleTimeout(cfg.IdleTimeout),
	}
	if cfg.TLS != nil {
		opts = append(opts,
			std.WithTLS(cfg.TLS),
			std.WithTLSHandshakeTimeout(cfg.TLSHandshakeTimeout),
		)
	}
	return opts
}

// serverOptions 是除 transport 之外的 gwx 装配项。单独拆出来是为了让测试
// 能用 gatewaytest 的内存引擎驱动同一套选项(顶号通知、优先级、reaper),
// 而不是在测试里重抄一遍配置。
func serverOptions(h gwx.Handler, cfg Config) []gwx.Option {
	return []gwx.Option{
		gwx.WithHandler(h),
		gwx.WithReaper(gwx.ReaperConfig{
			AuthTimeout:    cfg.AuthTimeout,
			MaxUnauth:      cfg.MaxUnauth,
			MaxUnauthPerIP: cfg.MaxUnauthPerIP,
		}),
		gwx.WithDuplicateLoginNotice(func() *gwx.Frame {
			return &gwx.Frame{Cmd: CmdKick, Payload: encode(&gatewayv1.Kick{
				Reason: "logged in from another connection",
			})}
		}),
		gwx.WithPriority(func(f *gwx.Frame) gwx.Priority {
			// 心跳应答、错误、踢人通知不能被业务消息的积压拖住。
			switch f.Cmd {
			case CmdPong, CmdError, CmdKick:
				return gwx.PriorityHigh
			}
			return gwx.PriorityNormal
		}),
	}
}

// Serve 阻塞到 ctx 取消或全部引擎返回。
func (s *Server) Serve(ctx context.Context) error {
	s.log.Info("gateway listening")
	return s.srv.Serve(ctx)
}

// Shutdown 优雅关停:停止监听,对全部连接 CloseAfterFlush。
func (s *Server) Shutdown(ctx context.Context) error {
	return s.srv.Shutdown(ctx)
}

// Stats 返回接入层的累计计数。
func (s *Server) Stats() (authed, sent, failed int64) { return s.h.Stats() }

// ConnStats 返回当前已认证连接数与配额拒绝累计数,供监控采集。
func (s *Server) ConnStats() (authedNow, rejected int64) { return s.h.ConnStats() }

// IdleClosed 返回因读空闲超时被回收的连接数。
func (s *Server) IdleClosed() int64 { return s.h.idleClosed.Load() }

// SlowPushFailed 返回下行扇出里失败的连接数累计(Broadcast 的 queued 差额)。
func (s *Server) SlowPushFailed() int64 { return s.h.slowPushFailed.Load() }

// Online 返回当前连接数(含未认证)。
func (s *Server) Online() int64 { return s.srv.Online() }

// Addr 返回实际监听地址。Listen 配成 ":0" 时用它取真实端口 ——
// 测试与「把端口写进注册中心」都依赖它,而不是猜配置里的那个字符串。
func (s *Server) Addr() net.Addr { return s.addr }

// PushService 返回下行推送服务,供进程入口注册到 gRPC。
//
// 从 Server 上取而不是让入口自己拼装:codec 的 payload 上限在 New 里才定下来
// (配置值 + 默认值),入口那边看不到,自己传一个就等于写了第二份定义。
func (s *Server) PushService() *PushService {
	return NewPushService(s.srv.Registry(), s.maxPayload, s.log)
}
