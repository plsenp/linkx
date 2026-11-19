package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

	MaxPayload     int           // 单帧 payload 上限,默认 64KB
	SendTimeout    time.Duration // 等待 seq 的上限,默认 5s
	HistoryTimeout time.Duration // 历史查询的上限,默认 5s
	AuthTimeout    time.Duration // 接入后必须完成认证的时限,默认 10s
	MaxUnauth      int           // 全进程未认证连接上限,默认 10000
	MaxUnauthPerIP int           // 每 IP 未认证连接上限,默认 200
	Logger         *slog.Logger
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
// 后者走 HTTP Upgrade,由 mux 分流。
type Server struct {
	h          *Handler
	srv        *gwx.Server
	log        *slog.Logger
	maxPayload int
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

	tr := std.New(cfg.Listen, std.WithConnUpgrade(mux.Handler(mux.Config{
		WS: wsstream.UpgradeConn,
	})))

	h := NewHandler(ctx, HandlerConfig{
		Auth:           cfg.Auth,
		Sender:         cfg.Sender,
		Revoker:        cfg.Revoker,
		Presence:       cfg.Presence,
		History:        cfg.History,
		Exports:        cfg.Exports,
		Reads:          cfg.Reads,
		SendTimeout:    cfg.SendTimeout,
		HistoryTimeout: cfg.HistoryTimeout,
		MaxPayload:     cfg.MaxPayload,
		Logger:         cfg.Logger,
	})

	opts := append([]gwx.Option{gwx.WithTransport(tr, cd)}, serverOptions(h, cfg)...)
	srv, err := gwx.New(opts...)
	if err != nil {
		return nil, fmt.Errorf("gateway: build server: %w", err)
	}

	return &Server{h: h, srv: srv, log: cfg.Logger, maxPayload: cfg.MaxPayload}, nil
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

// Online 返回当前连接数(含未认证)。
func (s *Server) Online() int64 { return s.srv.Online() }

// PushService 返回下行推送服务,供进程入口注册到 gRPC。
//
// 从 Server 上取而不是让入口自己拼装:codec 的 payload 上限在 New 里才定下来
// (配置值 + 默认值),入口那边看不到,自己传一个就等于写了第二份定义。
func (s *Server) PushService() *PushService {
	return NewPushService(s.srv.Registry(), s.maxPayload, s.log)
}
