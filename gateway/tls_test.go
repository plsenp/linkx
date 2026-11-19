package gateway

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"errors"
	"io"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/gobwas/ws"
	"github.com/gobwas/ws/wsutil"
	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/transport/codec"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
)

// 这一组测试走真 socket:gwx 的内存引擎不经过 std 的监听器,TLS 是在
// tls.NewListener 那一层装上去的,内存引擎看不到它。
//
// 覆盖三条:
//   - TLS 上的裸帧能完成认证与发送(这条验证的是「TLS 之后还是原来那条链路」)
//   - 明文客户端连 TLS 端口拿不到任何响应(验证「强制」不是口号)
//   - wss 能完成握手(Web 端的唯一路径)

// selfSigned 生成一张自签证书。IP SAN 里带 127.0.0.1,这样客户端按地址拨号
// 也能过校验 —— 测试不该为了证书去改 hosts。
func selfSigned(t *testing.T) (tls.Certificate, *x509.CertPool) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成私钥: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "linkx-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("签发证书: %v", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("解析证书: %v", err)
	}

	pool := x509.NewCertPool()
	pool.AddCert(leaf)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, pool
}

// startTLS 起一个真监听的网关,监听端口交给内核分配。
func startTLS(t *testing.T, cert tls.Certificate) *Server {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	srv, err := New(ctx, Config{
		Listen: "127.0.0.1:0",
		Auth:   StaticTokens{"tk-1": 7},
		Sender: &fakeSender{res: Result{Seq: 42}},
		TLS: &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
			NextProtos:   []string{"http/1.1"},
		},
		TLSHandshakeTimeout: 3 * time.Second,
		Logger:              testLogger(),
	})
	if err != nil {
		cancel()
		t.Fatalf("起网关: %v", err)
	}
	go func() { _ = srv.Serve(ctx) }()

	t.Cleanup(func() {
		sctx, scancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer scancel()
		_ = srv.Shutdown(sctx)
		cancel()
	})
	return srv
}

// framePeer 是「字节流 + LengthField + protobuf」的最小客户端。
//
// 它同时用于 TCP 与 WS:TLS 与 WS 都只是把字节流换个来源,帧语义一模一样。
// 用同一个结构体读两种连接,本身就是「分层没有泄漏」的一个断言。
type framePeer struct {
	t    *testing.T
	conn net.Conn
	cd   *codec.LengthField
	seq  uint32
}

func newPeer(t *testing.T, nc net.Conn) *framePeer {
	t.Helper()
	cd, err := codec.NewLengthField(codec.LengthFieldConfig{
		MaxPayload: 1 << 20, CmdSize: 1, SeqSize: 4,
	})
	if err != nil {
		t.Fatalf("建 codec: %v", err)
	}
	return &framePeer{t: t, conn: nc, cd: cd}
}

func (p *framePeer) send(cmd uint16, m proto.Message) uint32 {
	p.t.Helper()
	p.seq++
	payload, err := proto.Marshal(m)
	if err != nil {
		p.t.Fatalf("marshal: %v", err)
	}
	b, err := p.cd.Encode(&gwx.Frame{Cmd: cmd, Seq: p.seq, Payload: payload})
	if err != nil {
		p.t.Fatalf("encode: %v", err)
	}
	_ = p.conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if _, err := p.conn.Write(b); err != nil {
		p.t.Fatalf("write: %v", err)
	}
	return p.seq
}

// recv 读到 want/seq 匹配的帧为止。Push 与 Error 都可能插在中间,
// 不匹配的帧直接跳过 —— 本组测试只关心认证与发送两条往返。
func (p *framePeer) recv(want uint16, seqNo uint32) *gwx.Frame {
	p.t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		_ = p.conn.SetReadDeadline(deadline)
		f, err := p.readFrame()
		if err != nil {
			p.t.Fatalf("等 cmd=%d seq=%d: %v", want, seqNo, err)
		}
		if f.Cmd == want && f.Seq == seqNo {
			return f
		}
		if f.Cmd == CmdError && f.Seq == seqNo {
			var e gatewayv1.Error
			_ = proto.Unmarshal(f.Payload, &e)
			p.t.Fatalf("cmd=%d 收到错误帧: %v %s", want, e.GetCode(), e.GetMsg())
		}
	}
}

func (p *framePeer) readFrame() (*gwx.Frame, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(p.conn, hdr[:]); err != nil {
		return nil, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	buf := make([]byte, 4+n)
	copy(buf, hdr[:])
	if _, err := io.ReadFull(p.conn, buf[4:]); err != nil {
		return nil, err
	}
	f, _, err := p.cd.Decode(buf)
	return f, err
}

func (p *framePeer) auth(token string) int64 {
	p.t.Helper()
	seq := p.send(CmdAuth, &gatewayv1.AuthRequest{Token: token, Device: "tls-test", Proto: 1})
	f := p.recv(CmdAuthOK, seq)
	var ok gatewayv1.AuthOK
	if err := proto.Unmarshal(f.Payload, &ok); err != nil {
		p.t.Fatalf("解 AuthOK: %v", err)
	}
	return ok.Uid
}

// TestTLSFrame 是「TLS 之后还是原来那条链路」的正面验证:
// 握手 → 认证 → 发送 → 拿到 seq。
func TestTLSFrame(t *testing.T) {
	cert, pool := selfSigned(t)
	srv := startTLS(t, cert)

	nc, err := tls.Dial("tcp", srv.Addr().String(), &tls.Config{RootCAs: pool})
	if err != nil {
		t.Fatalf("TLS 拨号: %v", err)
	}
	defer nc.Close()

	if v := nc.ConnectionState().Version; v < tls.VersionTLS12 {
		t.Fatalf("协商到了 %x,不能低于 TLS 1.2", v)
	}

	p := newPeer(t, nc)
	if uid := p.auth("tk-1"); uid != 7 {
		t.Fatalf("uid = %d,期望 7", uid)
	}

	seq := p.send(CmdSend, &gatewayv1.SendRequest{Conv: "c1", Cmid: "m1", Body: []byte("hi")})
	f := p.recv(CmdSendAck, seq)
	var ack gatewayv1.SendAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		t.Fatalf("解 SendAck: %v", err)
	}
	if ack.Seq != 42 {
		t.Fatalf("ack.seq = %d,期望 42", ack.Seq)
	}
}

// TestTLSRejectsPlaintext 是「强制」的验证:明文客户端连上来之后,
// 服务端在读 TLS 记录头时就发现不对并关闭连接,客户端一个字节都拿不到。
func TestTLSRejectsPlaintext(t *testing.T) {
	cert, _ := selfSigned(t)
	srv := startTLS(t, cert)

	nc, err := net.Dial("tcp", srv.Addr().String())
	if err != nil {
		t.Fatalf("明文拨号: %v", err)
	}
	defer nc.Close()

	p := newPeer(t, nc)
	p.send(CmdAuth, &gatewayv1.AuthRequest{Token: "tk-1", Device: "x", Proto: 1})

	// 服务端会把明文当成畸形的 TLS 记录。可能是 EOF(它主动关),也可能是
	// 我们读超时(它在等更多 ClientHello 字节)—— 两种都算「没拿到响应」,
	// 但绝不能出现 AuthOK。
	_ = nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	var one [1]byte
	if _, err := nc.Read(one[:]); err == nil {
		t.Fatalf("明文连接收到了 %d 字节,服务端没有拒绝它", one[0])
	}
}

// TestTLSWebSocket 覆盖 Web 端的唯一路径。
//
// 用 gobwas 的 Dialer 而不是 wsstream.Dial:后者不带 TLS 配置,自签证书
// 会走系统根,验不了这条链路。
func TestTLSWebSocket(t *testing.T) {
	cert, pool := selfSigned(t)
	srv := startTLS(t, cert)

	d := ws.Dialer{TLSConfig: &tls.Config{RootCAs: pool}}
	nc, br, _, err := d.Dial(context.Background(), "wss://"+srv.Addr().String())
	if err != nil {
		t.Fatalf("wss 拨号: %v", err)
	}
	defer nc.Close()

	var src io.Reader = nc
	if br != nil {
		src = br
	}
	p := newPeer(t, &wsConn{
		Conn: nc,
		r:    wsutil.NewReader(src, ws.StateClientSide),
		next: true,
	})
	if uid := p.auth("tk-1"); uid != 7 {
		t.Fatalf("uid = %d,期望 7", uid)
	}

	// 顺带验「一条 WS message 可能装多个帧」不会破:两次 send 是两条
	// message,但读侧看到的是同一条字节流,帧边界由 LengthField 决定。
	seq := p.send(CmdSend, &gatewayv1.SendRequest{Conv: "c2", Cmid: "m2", Body: []byte("ws")})
	f := p.recv(CmdSendAck, seq)
	var ack gatewayv1.SendAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		t.Fatalf("解 SendAck: %v", err)
	}
	if ack.Seq != 42 {
		t.Fatalf("ack.seq = %d,期望 42", ack.Seq)
	}
}

// wsConn 把 WS 的 message 边界还原成字节流,与服务端 wsstream 的语义对称。
//
// 这里刻意不 import wsstream:那是服务端包,而且它的 Dial 不带 TLS 配置。
// 在测试里重写一遍读写,顺带让「客户端拼接行为」也是被验证的 —— 只调库的话,
// 断言证明的是库,不是协议。
//
// 读侧必须跨 message 连续:服务端的 writeBatch 会把多条帧攒进一条 message,
// 也可能把一帧拆到多条里。两种情况对上层的表现都只是「字节流」。
type wsConn struct {
	net.Conn
	r *wsutil.Reader
	// next 表示「当前没有正在读的帧,下轮要 NextFrame」。
	//
	// 少了这个标志就会变成「每次 Read 都 NextFrame」:上层一次只读 4 字节
	// 帧头,剩下的 payload 会被当成新帧头解析,报出来的错是
	// "control frame is not final" —— 一个完全不指向根因的错误。
	next bool
}

func (c *wsConn) Read(p []byte) (int, error) {
	for {
		if c.next {
			hdr, err := c.r.NextFrame()
			if err != nil {
				return 0, err
			}
			if hdr.OpCode.IsControl() {
				// 客户端不该收到 ping(gobwas 的 Reader 会自动回 pong),
				// 但 close 会走到这里:把 payload 读干净,让下一次
				// NextFrame 拿到 EOF。
				if _, err := io.Copy(io.Discard, c.r); err != nil {
					return 0, err
				}
				continue
			}
			c.next = false
		}

		n, err := c.r.Read(p)
		switch {
		case errors.Is(err, io.EOF):
			c.next = true // 这条 message 读完,下轮换下一条
			if n > 0 {
				return n, nil
			}
		case err != nil:
			return n, err
		case n == 0:
			// Reader 跳过中间控制帧后会返回 (0, nil),继续。
		default:
			return n, nil
		}
	}
}

func (c *wsConn) Write(p []byte) (int, error) {
	w := wsutil.NewWriter(c.Conn, ws.StateClientSide, ws.OpBinary)
	if _, err := w.Write(p); err != nil {
		return 0, err
	}
	return len(p), w.Flush()
}
