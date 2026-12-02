package wire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"google.golang.org/grpc"

	"github.com/plsenp/linkx/internal/admin"
	"github.com/plsenp/linkx/internal/app"
	"github.com/plsenp/linkx/internal/archive"
	"github.com/plsenp/linkx/internal/caller"
	"github.com/plsenp/linkx/internal/conv"
	"github.com/plsenp/linkx/internal/history"
	"github.com/plsenp/linkx/internal/ingress"
	"github.com/plsenp/linkx/internal/obs"
	"github.com/plsenp/linkx/internal/profile"
	"github.com/plsenp/linkx/internal/read"
	"github.com/plsenp/linkx/internal/store"
	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	profilev1 "github.com/plsenp/linkx/proto/linkx/profile/v1"
	readv1 "github.com/plsenp/linkx/proto/linkx/read/v1"
)

// EntryConfig 是入口进程(core / ingress)的**运行期**装配参数。
// JSON 配置形状见 EntrySettings;这里只放已解析好的值,便于测试与复用。
type EntryConfig struct {
	// Listen 是用户 RPC 的 gRPC 监听地址。
	Listen  string
	Admin   Admin
	NATSURL string
	Kafka   Kafka

	Callers caller.Settings
	// Validation 是成员/封禁校验开关。内容校验始终开启,不受它控制。
	Validation Validation

	SendTimeout time.Duration
	// ProducerLinger 是 ingress 写 raw 的 producer linger(0 = 不 linger)。
	ProducerLinger    time.Duration
	OutboxInterval    time.Duration
	EventSyncTimeout  time.Duration
	RevokeWindow      time.Duration
	AdminRevokeWindow time.Duration

	ObjectStore archive.S3Config
	ColdHTTP    ColdHTTP

	// Receipts 是可选的 NATS 连接:调用方已有连接就传进来复用,
	// 为 nil 时 Entry 自建一条并负责关闭。
	Receipts *nats.Conn

	// Obs 是可选的观测句柄:非 nil 时给入口 gRPC 与管理端口挂
	// trace/metrics/错误日志拦截器。
	Obs *obs.Runtime
}

// Entry 是一组「入口服务」的装配结果:IngressService / ConvService /
// HistoryService / ReadService / ProfileService / AdminService / 冷读下载,
// 以及它们共享的 conv 状态、消息表与 outbox relay。
//
// 它不拥有进程生命周期:谁创建谁调 Close,启动/等待关停由 cmd 用 app.Group
// 完成 —— 这样 cmd 还能把自己的额外子系统(sequencer/store/pusher)挂在同一
// 个关停序列里。
type Entry struct {
	log *slog.Logger

	ing       *ingress.Ingress
	relay     *conv.Relay
	convStore *conv.Store
	msgStore  *store.Store

	lis      net.Listener
	gs       *grpc.Server
	adminLis net.Listener
	adminGS  *grpc.Server

	coldHTTP *http.Server

	receiptConn *nats.Conn
	ownReceipts bool
}

// NewEntry 装配入口服务。ctx 只用于冷读对象存储客户端的初始化。
//
// 装配顺序即依赖顺序:先 ingress(校验/投递都要它),再 conv/msg store,
// 再校验规则与 relay(ConvService 依赖 relay 做同步投递),最后才是各 gRPC
// 服务与可选的管理/冷读端口。
func NewEntry(ctx context.Context, cfg EntryConfig, pool *pgxpool.Pool, log *slog.Logger) (_ *Entry, err error) {
	e := &Entry{log: log}
	defer func() {
		if err != nil {
			_ = e.Close()
		}
	}()

	// ---- ingress:写 raw + 等 seq。Kafka 与 NATS 连接在这里建立, ----
	// ---- IngressService、ConvService 的 relay 共用这一个实例。    ----
	// 入口服务的阶段观测:produce(写 raw) / reply(等 seq) / send /
	// total。同一个指标,stage 标签区分两层的视角。
	var ingressStages StageObserver
	if cfg.Obs != nil {
		if mx := cfg.Obs.Metrics(); mx != nil {
			ingressStages = StageMetrics(mx, "ingress_stage_seconds",
				"入口服务各阶段耗时(produce/reply/send/total)。")
		}
	}
	e.ing, err = ingress.New(ingress.Config{
		Brokers:        cfg.Kafka.Brokers,
		Topic:          cfg.Kafka.RawTopic,
		NATSURL:        cfg.NATSURL,
		ProducerLinger: cfg.ProducerLinger,
		Observer:       ingressStages,
		Logger:         log,
	})
	if err != nil {
		return nil, err
	}

	// 校验读的状态与 ConvService 写的状态是同一个 Store —— 这不是巧合,
	// 是「每份状态只有一个写入方」的落地方式。
	e.convStore = conv.NewStore(pool)
	// 消息表:历史查询与「撤回哪一条」的判定都读它,同一个池。
	e.msgStore = store.New(pool)

	// 内容校验始终开着:它不查库、不看会话状态,只判「正文本身合不合规」。
	// 成员与封禁校验跟着 validation 开关走 —— 那个开关的语义是「信任调用方」,
	// 只在本地联调时用。
	validator := ingress.Validator(ingress.Chain{&ingress.ContentRules{}})
	var revokePolicy ingress.RevokePolicy
	var cardUpdatePolicy ingress.CardUpdatePolicy
	if cfg.Validation.On() {
		validator = ingress.Chain{
			ingress.NewRules(ingress.RulesConfig{Status: e.convStore}),
			&ingress.ContentRules{},
		}
		revokePolicy = ingress.NewRevokeRules(ingress.RevokeRulesConfig{
			Targets: e.msgStore,
			Window:  cfg.RevokeWindow,
		})
		// 卡片状态更新:目标必须是一条已落库的卡片消息。
		cardUpdatePolicy = ingress.NewCardUpdateRules(ingress.CardUpdateRulesConfig{
			Targets: e.msgStore,
		})
	} else {
		// 关掉校验等于「任何持有有效 token 的用户都能往任意会话发消息」。
		log.Warn("成员校验已关闭:所有消息跳过成员与封禁检查(内容校验仍生效)")
		log.Warn("撤回校验已关闭:任何人都能撤回任何人的消息(仅本地联调)")
	}

	// ---- gRPC:对网关与业务后端的入口面 ----
	e.lis, err = net.Listen("tcp", cfg.Listen)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", cfg.Listen, err)
	}
	// 观测拦截器放在最外层:先建 span/记指标,鉴权拒绝也会被记录。
	serverOpts := obs.ServerOptionsFor(cfg.Callers.ServerOptions(), cfg.Obs)
	serverOpts = append(serverOpts, app.ServerOptions()...)
	e.gs = grpc.NewServer(serverOpts...)

	// 后台撤回的判定。它不跟 validation 开关走:那个开关的语义是
	// 「信任调用方」,而后台撤回本来就只有被令牌认证为管理端的调用方
	// 才够得着 —— 两道门是独立的。
	adminRevoke := ingress.AdminRevokePolicy(ingress.NewAdminRevokeRules(ingress.AdminRevokeRulesConfig{
		Targets: e.msgStore,
		Window:  cfg.AdminRevokeWindow,
	}))

	ingressv1.RegisterIngressServiceServer(e.gs, ingress.NewService(ingress.ServiceConfig{
		Deliverer:         e.ing,
		Validator:         validator,
		RevokePolicy:      revokePolicy,
		AdminRevokePolicy: adminRevoke,
		CardUpdatePolicy:  cardUpdatePolicy,
		SendTimeout:       cfg.SendTimeout,
		Observer:          ingressStages,
		Logger:            log,
	}))

	// ---- outbox relay:把状态变更事件投到 raw ----
	//
	// 先于 ConvService 构造:管理接口在返回前要用它把事件同步推进 raw,
	// 否则「加人」的响应会先于「X 加入群聊」出现在时间线上。
	e.relay = conv.NewRelay(conv.RelayConfig{
		Store:    e.convStore,
		Deliver:  e.ing,
		Interval: cfg.OutboxInterval,
		Logger:   log,
	})
	convv1.RegisterConvServiceServer(e.gs, conv.NewService(conv.ServiceConfig{
		Store:       e.convStore,
		Pusher:      e.relay,
		SyncTimeout: cfg.EventSyncTimeout,
		Logger:      log,
	}))

	// ---- 历史与冷读 ----
	//
	// 与 store 消费者解耦:消费者可能被关掉(形态 B 里 store 独立部署),
	// 而历史查询读的是同一张表,不依赖那个消费者在不在跑。
	//
	// 对象存储没配就不装配冷读:List 的 older 恒为 NONE,导出 RPC 返回
	// Unimplemented —— 「没有冷数据」和「读不了冷数据」对客户端是同一件事。
	var (
		coldIndex  history.Cold
		coldExport history.Exports
		download   *history.Download
	)
	if cfg.ObjectStore.Endpoint != "" {
		blob, err := archive.NewS3(ctx, cfg.ObjectStore)
		if err != nil {
			return nil, err
		}
		tasks := archive.NewTasks(pool, archive.TasksConfig{})
		coldIndex = archive.NewIndex(pool)
		coldExport = tasks
		download, err = history.NewDownload(history.DownloadConfig{
			Tasks: tasks, Blob: blob, Access: e.convStore, Logger: log,
		})
		if err != nil {
			return nil, err
		}
	} else {
		log.Warn("object_store 未配置:历史查询只覆盖热窗口,更早的部分不可读")
	}

	histSvc, err := history.New(history.Config{
		Loader:  e.msgStore,
		Access:  e.convStore,
		Exports: coldExport,
		Cold:    coldIndex,
		Logger:  log,
	})
	if err != nil {
		return nil, err
	}
	historyv1.RegisterHistoryServiceServer(e.gs, histSvc)

	// ---- 已读位置 ----
	//
	// MarkRead 落库后经 NATS 发一条回执事件(单聊),由 pusher 推给对方。
	// 发布连接与 raw 回复的连接分开:前者是业务事件流,后者是请求应答通道,
	// 生命周期与重连策略没有理由绑在一起。调用方已有连接时复用,没有就自建。
	if cfg.Receipts != nil {
		e.receiptConn = cfg.Receipts
	} else {
		e.receiptConn, err = app.ConnectNATS(cfg.NATSURL, "linkx-receipts")
		if err != nil {
			return nil, fmt.Errorf("nats(receipts): %w", err)
		}
		e.ownReceipts = true
	}
	readSvc, err := read.New(read.Config{
		Store:    read.NewStore(pool),
		Access:   e.convStore,
		Receipts: read.NewNATSPublisher(e.receiptConn, "", log),
		Logger:   log,
	})
	if err != nil {
		return nil, err
	}
	readv1.RegisterReadServiceServer(e.gs, readSvc)

	// ---- 用户资料投影 ----
	//
	// 读写都在这一张投影表上:写由业务方经 UpsertProfiles 同步,读由网关
	// 经 BatchGetProfiles 批量取。它和会话/历史没有依赖,装配位置随意;
	// 放在这里只是跟着 gRPC 服务注册的阅读顺序。
	//
	// **UpsertProfiles 是写操作,权限靠 caller 白名单(默认拒绝)。** 部署时
	// 必须在 auth.callers 里给业务方显式加:
	//
	//	"/linkx.profile.v1.ProfileService/UpsertProfiles"
	//
	// 没配的表现是同步调用 PermissionDenied —— 这是正确的故障方向:
	// 漏配写不进来(读端还能用 uid 兜底),而不是谁都能改别人的资料。
	// 网关要读 BatchGetProfiles,它的 caller 也要单独授权该方法。
	// 示例见 cmd/core/config.example.json 与 cmd/ingress/config.example.json 的 "oa"。
	profilev1.RegisterProfileServiceServer(e.gs, profile.NewService(profile.ServiceConfig{
		Store:  profile.NewStore(pool),
		Logger: log,
	}))

	// ---- 管理查询:独立端口,显式配置才启动 ----
	if cfg.Admin.Enabled() {
		e.adminLis, err = net.Listen("tcp", cfg.Admin.Listen)
		if err != nil {
			return nil, fmt.Errorf("listen admin %s: %w", cfg.Admin.Listen, err)
		}
		e.adminGS = admin.NewServer(pool, cfg.Admin.Token, log,
			obs.ServerOptionsFor(nil, cfg.Obs)...)
		log.Info("admin service listening", "addr", cfg.Admin.Listen,
			"token", map[bool]string{true: "set", false: "EMPTY (all requests refused)"}[cfg.Admin.Token != ""])
	}

	// ---- 冷数据下载 ----
	//
	// 独立端口而不是挂在 gRPC 上:导出对象是几 MB 的 gzip,长连接的帧上限是 64KB。
	if download != nil && cfg.ColdHTTP.Addr != "" {
		e.coldHTTP = &http.Server{
			Addr:              cfg.ColdHTTP.Addr,
			Handler:           download.Handler(),
			ReadHeaderTimeout: 5 * time.Second,
			// 写超时不设:导出对象可能有几 MB,慢网络下固定超时会截断传输。
			// 真正的上限由请求的 context 控制。
		}
	}
	return e, nil
}

// ConvStore 是会话状态存储。内嵌 pusher 的 cmd/core 需要它算收件人。
func (e *Entry) ConvStore() *conv.Store { return e.convStore }

// MsgStore 是消息表。内嵌 store 消费者的 cmd/core 需要它落库。
func (e *Entry) MsgStore() *store.Store { return e.msgStore }

// GRPCServer 返回用户 RPC 的 server(关停时需要它)。
func (e *Entry) GRPCServer() *grpc.Server { return e.gs }

// HasAdmin 表示是否配置了管理查询端口。
func (e *Entry) HasAdmin() bool { return e.adminGS != nil }

// AdminServer 返回管理查询 server;未启用时为 nil。
func (e *Entry) AdminServer() *grpc.Server { return e.adminGS }

// HasColdHTTP 表示是否配置了冷数据下载端口。
func (e *Entry) HasColdHTTP() bool { return e.coldHTTP != nil }

// ServeGRPC 阻塞到 gRPC server 停止。正常停止返回 nil。
func (e *Entry) ServeGRPC() error { return serveGRPC(e.lis, e.gs) }

// ServeAdmin 阻塞到管理 server 停止;未启用时立即返回 nil。
func (e *Entry) ServeAdmin() error {
	if e.adminGS == nil {
		return nil
	}
	return serveGRPC(e.adminLis, e.adminGS)
}

// ServeColdHTTP 阻塞到冷读 HTTP 端口停止。未配置时立即返回 nil。
func (e *Entry) ServeColdHTTP() error {
	if e.coldHTTP == nil {
		return nil
	}
	e.log.Info("cold download listening", "addr", e.coldHTTP.Addr)
	if err := e.coldHTTP.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// ShutdownColdHTTP 停止冷读 HTTP 端口并等在途下载完成。
//
// 必须在 WaitRest **之前**调用:http.Server 不会因为进程 ctx 取消而自己退出,
// 它停在 ListenAndServe 里;而它又被 app.Group 登记为子系统。如果关停顺序是
// 「先等所有子系统退出、最后 Close」,就变成环等 —— 等一个只有 Close 才会
// 停掉的子系统。这个顺序问题单测发现不了,只有真跑一次关停才暴露。
func (e *Entry) ShutdownColdHTTP(ctx context.Context) error {
	if e.coldHTTP == nil {
		return nil
	}
	return e.coldHTTP.Shutdown(ctx)
}

// RelayRun 跑 outbox relay。
func (e *Entry) RelayRun(ctx context.Context) error { return e.relay.Run(ctx) }

// RelayStats 暴露 outbox relay 的累计计数(死信数),供指标注册。
func (e *Entry) RelayStats() conv.RelayStats {
	if e.relay == nil {
		return conv.RelayStats{}
	}
	return e.relay.Stats()
}

// IngressStats 暴露写入口的 NATS 连接状态与等 seq 超时计数,供指标注册。
// core 与 ingress 两个入口进程共用同一份实现,避免两处各写一遍。
func (e *Entry) IngressStats() (seqTimeouts int64, natsUp bool) {
	if e.ing == nil {
		return 0, false
	}
	return e.ing.Stats()
}

// Close 释放 Entry 持有的资源:冷读 HTTP、ingress 的 Kafka/NATS、自建的
// 回执连接。幂等,并由 cmd 在关停末尾调用(也可以在装配失败时安全调用)。
func (e *Entry) Close() error {
	if e.coldHTTP != nil {
		// 正常路径上 cmd 已经调用过 ShutdownColdHTTP;这里是兜底
		// (装配失败/提前返回)。http.Server.Shutdown 可以重复调用。
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = e.coldHTTP.Shutdown(ctx)
		cancel()
	}
	if e.lis != nil {
		_ = e.lis.Close()
		e.lis = nil
	}
	if e.adminLis != nil {
		_ = e.adminLis.Close()
		e.adminLis = nil
	}
	if e.ing != nil {
		e.ing.Close()
		e.ing = nil
	}
	if e.ownReceipts && e.receiptConn != nil {
		e.receiptConn.Close()
		e.receiptConn = nil
	}
	return nil
}

// serveGRPC 把「GracefulStop 之后 Serve 的返回值」归一到 nil。
func serveGRPC(lis net.Listener, gs *grpc.Server) error {
	if gs == nil || lis == nil {
		return nil
	}
	if err := gs.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return err
	}
	return nil
}

// shutdownEntry 是 ShutdownEntry 需要的能力集合。*Entry 实现它;拆成接口
// 是为了让"关停顺序"这条曾经出过真机 bug 的性质可以用假 entry 单测。
type shutdownEntry interface {
	GRPCServer() *grpc.Server
	AdminServer() *grpc.Server
	ShutdownColdHTTP(ctx context.Context) error
}

// ShutdownEntry 执行入口进程(core/ingress)的统一关停序列。
//
// 顺序本身就是正确性,不只是整理:
//
//  1. GracefulStop gRPC:不再接单,等在途请求。
//  2. 停冷读 HTTP:它是 app.Group 里的子系统,但只能靠 Shutdown 停下;
//     必须在 WaitRest 之前 —— 反过来会变成"等一个只有 Close 才会停的
//     子系统",这个环等单测发现不了,只有真跑一次关停才暴露。
//  3. beforeCancel(可选):站在"不再接单"与"停消费"之间。core 在这里停
//     sequencer(做最终快照);它必须早于根 ctx 取消,否则 sequencer 会硬停。
//  4. cancel 根 ctx:让 relay/消费者等子系统看到取消并退出。
//  5. WaitRest:等剩余子系统退出,收集第一个非"正常关停"的错误。
//
// 返回的错误已记过账(WaitFirst 消费掉的那一个不在其中);Pending>0 说明
// 有子系统没在超时内退出,打告警后继续返回 —— 进程已经走到这里,能做的
// Subsystem 是入口服务的一个可注册子系统。
type Subsystem struct {
	Name string
	Run  func() error
}

// Subsystems 返回入口服务的公共子系统清单(grpc / relay / admin / cold-http)。
//
// core 与 ingress 曾经各写一份 g.Go 注册样板:两边的重叠项(4 个)必须
// 逐字一致,漏改一边就会出现「进程起来了但某个服务没监听」——而这类问题
// 只在真正用到该服务时才暴露。清单只有一份后,新增/删除子系统改这里,
// 调用方用 for-range 注册,再追加自己特有的子系统(core 的 sequencer /
// store / pusher)。
func (e *Entry) Subsystems(rootCtx context.Context) []Subsystem {
	out := []Subsystem{
		{Name: "grpc", Run: e.ServeGRPC},
		{Name: "relay", Run: func() error { return e.RelayRun(rootCtx) }},
	}
	if e.HasAdmin() {
		out = append(out, Subsystem{Name: "admin-grpc", Run: e.ServeAdmin})
	}
	if e.HasColdHTTP() {
		out = append(out, Subsystem{Name: "cold-http", Run: e.ServeColdHTTP})
	}
	return out
}

// 只有留下可排查的日志。
func ShutdownEntry(
	ctx context.Context,
	log *slog.Logger,
	g *app.Group,
	entry shutdownEntry,
	beforeCancel func(context.Context),
	cancel context.CancelFunc,
) error {
	app.GracefulStopGRPC(ctx, log, entry.GRPCServer(), entry.AdminServer())
	if err := entry.ShutdownColdHTTP(ctx); err != nil {
		log.Warn("cold http shutdown", "err", err)
	}
	if beforeCancel != nil {
		beforeCancel(ctx)
	}
	cancel()

	first := g.WaitRest(ctx)
	if g.Pending() > 0 {
		log.Warn("subsystems did not stop in time", "pending", g.Pending())
	}
	return first
}
