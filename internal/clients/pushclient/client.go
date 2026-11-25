// Package pushclient 把 GatewayPushService 包成 pusher.Client。
//
// 连接按网关地址池化:同一台网关上的所有推送复用一条 HTTP/2 连接,
// 与「每次 Push 建一条」相比省掉 TCP + TLS + HTTP/2 preface 的固定开销 ——
// 而推送是高频短请求,固定开销占大头。
package pushclient

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/plsenp/linkx/internal/pusher"
	"github.com/plsenp/linkx/internal/seqmsg"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

const (
	// gcThreshold 是触发回收的连接数下限。低于它不做扫描:网关数量正常
	// 就是个位到几十,为这点条目跑 GC 不划算。
	gcThreshold = 128
	// gcInterval 是两次扫描的最小间隔。
	gcInterval = time.Minute
	// idleTimeout 是连接闲置多久后关闭。滚动发布会让网关地址变化
	// (host:port 里的 port 常变),旧地址不能永久留着。
	idleTimeout = 10 * time.Minute
)

type entry struct {
	conn *grpc.ClientConn
	cli  gatewayv1.GatewayPushServiceClient
	// lastUsed 是最后一次使用的时间(UnixNano),GC 用。
	lastUsed atomic.Int64
}

// Client 实现 pusher.Client。并发安全。
type Client struct {
	mu     sync.Mutex
	conns  map[string]*entry
	lastGC time.Time
	log    *slog.Logger
	dial   []grpc.DialOption
}

// New 构造客户端。opts 用于注入拨号选项(生产要 mTLS 就传自己的
// DialOption);留空走明文,与其余服务间调用一致。
func New(log *slog.Logger, opts ...grpc.DialOption) *Client {
	if log == nil {
		log = slog.Default()
	}
	// 明文在前、调用方的选项在后:后者覆盖前者。不能写成「opts 为空才补」,
	// 否则传了鉴权拦截器就没有传输凭证了。
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, opts...)
	return &Client{
		conns: make(map[string]*entry),
		log:   log,
		dial:  opts,
	}
}

// Close 关掉全部连接。
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for addr, e := range c.conns {
		if err := e.conn.Close(); err != nil {
			c.log.Debug("close gateway conn", "addr", addr, "err", err)
		}
		delete(c.conns, addr)
	}
}

// Push 实现 pusher.Client。
func (c *Client) Push(ctx context.Context, gateway string, m seqmsg.Message, uids []int64) (pusher.Result, error) {
	e, err := c.get(gateway)
	if err != nil {
		return pusher.Result{}, err
	}
	resp, err := e.cli.Push(ctx, &gatewayv1.PushRequest{
		Msg: &gatewayv1.Push{
			Conv: m.Conv,
			Seq:  m.Seq,
			Body: m.Body,
			// 线上是十进制字符串,与 kafka header 里的 sender 保持同一形态:
			// 两处用不同形态只会让排查时多一次心算。
			Sender: strconv.FormatInt(m.Sender, 10),
			Ts:     m.Ts,
			Kind:   m.Kind,
		},
		Uids: uids,
	})
	if err != nil {
		// 只有"连接本身不可用"才丢弃池化连接:不丢的话,gRPC 的重连退避会把
		// 一次网关故障放大成一个持续的投递失败窗口 —— 多网关端到端里实测,
		// 网关重启后的两条消息都撞在退避窗口里白白丢掉。丢掉它,下一条推送
		// 重新拨号,丢失窗口收敛为网关真实不可达的那一段(见 HANDOVER §10)。
		//
		// 但超时/取消不是连接故障:网关只是慢,或调用方(可能是回执回调与
		// 消息消费两条并发路径之一)先放弃了。关掉共享连接会把一次慢调用
		// 放大成该网关所有在途推送失败 —— 这是比一次超时更糟的结果。
		if shouldDropConn(err) {
			c.drop(gateway, e)
		}
		return pusher.Result{}, fmt.Errorf("pushclient: %s: %w", gateway, err)
	}
	return pusher.Result{
		Delivered: resp.GetDelivered(),
		Failed:    resp.GetFailed(),
		Offline:   resp.GetOffline(),
	}, nil
}

// shouldDropConn 判断一次 Push 失败是否说明池化连接本身已经不可用。
//
// gRPC 把"连接不可用"统一成 Unavailable:对端关闭、地址变化、握手失败、
// 连接进入重连退避都是这一档。其余错误码都与连接健康无关:
//
//	DeadlineExceeded / Canceled  网关只是慢,或调用方放弃
//	ResourceExhausted            限流
//	InvalidArgument 等           业务语义错误
//
// 把这些也当成连接故障,会把一次慢调用变成同网关全部在途推送失败。
func shouldDropConn(err error) bool {
	return status.Code(err) == codes.Unavailable
}

// drop 只在这条连接还是登记的那条时才丢弃:并发推送可能已经换了新连接。
// 关闭一条并发在用的连接没有额外伤害 —— 在途 RPC 本来就在报错。
func (c *Client) drop(addr string, e *entry) {
	c.mu.Lock()
	if c.conns[addr] == e {
		delete(c.conns, addr)
	}
	c.mu.Unlock()
	_ = e.conn.Close()
}

// get 取(或建)某台网关的连接。
func (c *Client) get(addr string) (*entry, error) {
	c.mu.Lock()
	e := c.conns[addr]
	if e != nil {
		c.mu.Unlock()
		e.lastUsed.Store(time.Now().UnixNano())
		return e, nil
	}
	conn, err := grpc.NewClient(passthrough(addr), c.dial...)
	if err != nil {
		c.mu.Unlock()
		return nil, fmt.Errorf("pushclient: dial %s: %w", addr, err)
	}
	e = &entry{conn: conn, cli: gatewayv1.NewGatewayPushServiceClient(conn)}
	e.lastUsed.Store(time.Now().UnixNano())
	c.conns[addr] = e
	c.mu.Unlock()

	c.gc(time.Now())
	return e, nil
}

// passthrough 让 grpc.NewClient 跳过 DNS 解析。
//
// addr 来自网关的在线注册表(存在 Redis 里的值),它已经是 host:port 了,
// 不需要 resolver 再解释一遍。grpc.NewClient 从 1.63 起默认用 dns resolver,
// 对 "gw1" 这种无 scheme 的短名会解析失败,报 "produced zero addresses" ——
// 一个和真实原因(这是个直连地址)完全无关的错误。
func passthrough(addr string) string {
	if strings.Contains(addr, "://") {
		return addr
	}
	return "passthrough:///" + addr
}

// gc 回收长期闲置的连接。
//
// 网关地址来自 Redis 的 presence 记录,滚动发布会不断产生新地址。不回收的话
// 进程跑几天就会攒下几百条已经不可能再被拨到的连接,每条都占着 HTTP/2
// 连接与后台重连的 goroutine。
func (c *Client) gc(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.conns) < gcThreshold || now.Sub(c.lastGC) < gcInterval {
		return
	}
	c.lastGC = now

	cutoff := now.Add(-idleTimeout).UnixNano()
	for addr, e := range c.conns {
		if e.lastUsed.Load() > cutoff {
			continue
		}
		if err := e.conn.Close(); err != nil {
			c.log.Debug("close idle gateway conn", "addr", addr, "err", err)
		}
		delete(c.conns, addr)
	}
}
