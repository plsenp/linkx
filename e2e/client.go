package main

import (
	"crypto/tls"
	"encoding/binary"
	"fmt"
	"github.com/plsenp/gwx"
	"github.com/plsenp/gwx/transport/codec"
	"google.golang.org/protobuf/proto"
	"io"
	"net"
	"sync"
	"time"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

const (
	cmdAuth          = uint16(gatewayv1.Cmd_CMD_AUTH)
	cmdAuthOK        = uint16(gatewayv1.Cmd_CMD_AUTH_OK)
	cmdSend          = uint16(gatewayv1.Cmd_CMD_SEND)
	cmdSendAck       = uint16(gatewayv1.Cmd_CMD_SEND_ACK)
	cmdPush          = uint16(gatewayv1.Cmd_CMD_PUSH)
	cmdError         = uint16(gatewayv1.Cmd_CMD_ERROR)
	cmdHistory       = uint16(gatewayv1.Cmd_CMD_HISTORY)
	cmdHistoryResult = uint16(gatewayv1.Cmd_CMD_HISTORY_RESULT)

	cmdExportCreate       = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_CREATE)
	cmdExportCreateResult = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_CREATE_RESULT)
	cmdExportGet          = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_GET)
	cmdExportGetResult    = uint16(gatewayv1.Cmd_CMD_HISTORY_EXPORT_GET_RESULT)

	cmdRevoke    = uint16(gatewayv1.Cmd_CMD_REVOKE)
	cmdRevokeAck = uint16(gatewayv1.Cmd_CMD_REVOKE_ACK)

	cmdRead            = uint16(gatewayv1.Cmd_CMD_READ)
	cmdReadAck         = uint16(gatewayv1.Cmd_CMD_READ_ACK)
	cmdReadQuery       = uint16(gatewayv1.Cmd_CMD_READ_QUERY)
	cmdReadQueryResult = uint16(gatewayv1.Cmd_CMD_READ_QUERY_RESULT)
	cmdDialogs         = uint16(gatewayv1.Cmd_CMD_DIALOGS)
	cmdDialogsResult   = uint16(gatewayv1.Cmd_CMD_DIALOGS_RESULT)

	cmdConvOp            = uint16(gatewayv1.Cmd_CMD_CONV_OP)
	cmdConvOpResult      = uint16(gatewayv1.Cmd_CMD_CONV_OP_RESULT)
	cmdConvMembers       = uint16(gatewayv1.Cmd_CMD_CONV_MEMBERS)
	cmdConvMembersResult = uint16(gatewayv1.Cmd_CMD_CONV_MEMBERS_RESULT)
	cmdProfiles          = uint16(gatewayv1.Cmd_CMD_PROFILES)
	cmdProfilesResult    = uint16(gatewayv1.Cmd_CMD_PROFILES_RESULT)
)

// client 是网关协议的最小客户端:裸 TCP + LengthField 分帧 + protobuf payload。
//
// 它刻意不复用服务端的任何东西(除了 codec),这样「协议在两边解释一致」
// 才是被验证的,而不是被同一份代码保证的。
type client struct {
	conn net.Conn
	cd   gwx.Codec
	uid  int64

	mu      sync.Mutex
	seq     uint32
	pending []*gwx.Frame // 收到但还没人等的帧(Push 是异步的,会插在中间)

	in   chan *gwx.Frame
	dead chan struct{}
}

func dial(addr string) (*client, error) {
	// e2e 的网关一律开 TLS。这条路径必须在这里被覆盖:单测起的是进程内的
	// 服务,看不到「配置文件里的证书路径能不能真的装上」。
	//
	// 自签证书所以跳过验证 —— 这里验的是链路加密与「TLS 之后协议还通」,
	// PKI 的正确性归 crypto/tls 自己。
	d := &net.Dialer{Timeout: 3 * time.Second}
	conn, err := tls.DialWithDialer(d, "tcp", addr, &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		return nil, err
	}
	cd, err := codec.NewLengthField(codec.LengthFieldConfig{
		MaxPayload: 1 << 20,
		CmdSize:    1,
		SeqSize:    4,
	})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	c := &client{
		conn: conn,
		cd:   cd,
		in:   make(chan *gwx.Frame, 128),
		dead: make(chan struct{}),
	}
	go c.readLoop()
	return c, nil
}

func (c *client) Close() {
	_ = c.conn.Close()
	<-c.dead
}

func (c *client) readLoop() {
	defer close(c.dead)
	for {
		var hdr [4]byte
		if _, err := io.ReadFull(c.conn, hdr[:]); err != nil {
			return
		}
		n := binary.BigEndian.Uint32(hdr[:])
		buf := make([]byte, 4+n)
		copy(buf, hdr[:])
		if _, err := io.ReadFull(c.conn, buf[4:]); err != nil {
			return
		}
		f, _, err := c.cd.Decode(buf)
		if err != nil {
			return
		}
		select {
		case c.in <- f:
		case <-time.After(2 * time.Second):
			// 测试客户端不处理背压:等不到消费者就丢掉,免得 readLoop 卡死
			// 让连接假死。
			fmt.Printf("  ! 客户端接收缓冲满,丢弃 cmd=%d\n", f.Cmd)
		}
	}
}

func (c *client) send(cmd uint16, payload []byte) uint32 {
	c.mu.Lock()
	c.seq++
	seq := c.seq
	c.mu.Unlock()

	b, err := c.cd.Encode(&gwx.Frame{Cmd: cmd, Seq: seq, Payload: payload})
	if err != nil {
		fatal("encode", err)
	}
	if _, err := c.conn.Write(b); err != nil {
		fatal("write", err)
	}
	return seq
}

// takePending 在缓存里找第一个满足 pred 的帧并移除。
//
// 不能「取队头 -> 不匹配就放回队尾」:那样缓存里只有一条不相关的帧时,
// 每次都会取到同一帧,真正的目标永远排在它后面 —— 表现是明明服务端已经
// 回了,客户端却一直等到超时。
func (c *client) takePending(pred func(*gwx.Frame) bool) *gwx.Frame {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, f := range c.pending {
		if pred(f) {
			c.pending = append(c.pending[:i], c.pending[i+1:]...)
			return f
		}
	}
	return nil
}

func (c *client) stash(f *gwx.Frame) {
	c.mu.Lock()
	c.pending = append(c.pending, f)
	c.mu.Unlock()
}

func matchReq(cmd uint16, seq uint32) func(*gwx.Frame) bool {
	return func(f *gwx.Frame) bool {
		// 错误帧也是这个请求的应答,交给调用方判断。
		return f.Seq == seq && (f.Cmd == cmd || f.Cmd == cmdError)
	}
}

// expect 等一个 (cmd, seq) 匹配的帧。不匹配的存起来 —— Push 随时可能插进来。
func (c *client) expect(cmd uint16, seq uint32, timeout time.Duration) *gwx.Frame {
	match := matchReq(cmd, seq)
	if f := c.takePending(match); f != nil {
		return f
	}
	deadline := time.Now().Add(timeout)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			fail("等 cmd=%d seq=%d 超时", cmd, seq)
			return nil
		}
		select {
		case f := <-c.in:
			if match(f) {
				return f
			}
			c.stash(f)
		case <-time.After(remain):
			fail("等 cmd=%d seq=%d 超时", cmd, seq)
			return nil
		case <-c.dead:
			fail("连接已关闭,cmd=%d seq=%d", cmd, seq)
			return nil
		}
	}
}

func (c *client) auth(token, device string) {
	seq := c.send(cmdAuth, mustMarshal(&gatewayv1.AuthRequest{
		Token: token, Device: device, Proto: 1,
	}))
	f := c.expect(cmdAuthOK, seq, 3*time.Second)
	if f == nil {
		fatal("auth", fmt.Errorf("no AuthOK"))
	}
	// 错误帧也是这次请求的应答。不判的话,Error{code=2} 会被解成
	// AuthOK{uid=2} —— 一个不存在的用户,而后续所有断言都在这个错误
	// 身份上继续跑。StaticTokens 时代认证从不失败,这个坑一直没露头;
	// 认证切到独立服务之后,「token 被拒」成了正常路径,它第一次炸了出来。
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fatal("auth", fmt.Errorf("error frame: %v %s", e.GetCode(), e.GetMsg()))
	}
	var ok gatewayv1.AuthOK
	if err := proto.Unmarshal(f.Payload, &ok); err != nil {
		fatal("decode AuthOK", err)
	}
	if ok.Uid == 0 {
		fatal("auth", fmt.Errorf("AuthOK 没带 uid"))
	}
	c.uid = ok.Uid
}

// authErr 认证并期望被拒,返回错误码。
//
// 与 auth 分开而不是加 wantErr 参数:成功路径要拿 uid 存到 c.uid,失败路径
// 没有这个动作 —— 混在一个函数里会让调用方以为"失败也设置了 uid"。
func (c *client) authErr(token, device string) gatewayv1.ErrorCode {
	seq := c.send(cmdAuth, mustMarshal(&gatewayv1.AuthRequest{
		Token: token, Device: device, Proto: 1,
	}))
	f := c.expect(cmdError, seq, 3*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("认证期望错误帧,拿到 cmd=%v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

func (c *client) sendMsg(conv, cmid string, text []byte) int64 {
	seq := c.send(cmdSend, mustMarshal(&gatewayv1.SendRequest{
		Conv: conv, Cmid: cmid, Body: textBody(text),
	}))
	f := c.expect(cmdSendAck, seq, 10*time.Second)
	if f == nil {
		fatal("send", fmt.Errorf("no ack"))
	}
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fatal("send", fmt.Errorf("error frame: %v %s", e.GetCode(), e.GetMsg()))
	}
	var ack gatewayv1.SendAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		fatal("decode SendAck", err)
	}
	return ack.Seq
}

// expectPush 等一条指定会话的推送。Push 的帧头 Seq 是 0(服务端主动发起),
// 所以只能按 Cmd + conv 匹配。
func (c *client) expectPush(conv string, timeout time.Duration) *gatewayv1.Push {
	return c.expectPushWhere(conv, nil, timeout)
}

// expectPushKind 等一条指定 kind 的推送。
//
// 撤回场景里同一个会话会连着来两条推送(原消息 + 撤回),只按 conv 匹配
// 会拿到错的那一条。按 kind 匹配之后,另一条留在 pending 里,后面还能取到。
func (c *client) expectPushKind(conv, kind string, timeout time.Duration) *gatewayv1.Push {
	return c.expectPushWhere(conv, func(p *gatewayv1.Push) bool { return p.GetKind() == kind }, timeout)
}

func (c *client) expectPushWhere(conv string, keep func(*gatewayv1.Push) bool, timeout time.Duration) *gatewayv1.Push {
	isPush := func(f *gwx.Frame) bool {
		if f.Cmd != cmdPush {
			return false
		}
		var p gatewayv1.Push
		if proto.Unmarshal(f.Payload, &p) != nil || p.GetConv() != conv {
			return false
		}
		return keep == nil || keep(&p)
	}
	unmarshal := func(f *gwx.Frame) *gatewayv1.Push {
		var p gatewayv1.Push
		if err := proto.Unmarshal(f.Payload, &p); err != nil {
			fail("解 Push: %v", err)
			return &gatewayv1.Push{}
		}
		return &p
	}

	if f := c.takePending(isPush); f != nil {
		return unmarshal(f)
	}
	deadline := time.Now().Add(timeout)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			fail("%d 等 %s 的推送超时", c.uid, conv)
			return &gatewayv1.Push{}
		}
		select {
		case f := <-c.in:
			if isPush(f) {
				return unmarshal(f)
			}
			c.stash(f)
		case <-time.After(remain):
			fail("%d 等 %s 的推送超时", c.uid, conv)
			return &gatewayv1.Push{}
		case <-c.dead:
			fail("%d 连接已关闭,等推送失败", c.uid)
			return &gatewayv1.Push{}
		}
	}
}

func (c *client) history(req *gatewayv1.HistoryRequest) *gatewayv1.HistoryResult {
	seq := c.send(cmdHistory, mustMarshal(req))
	f := c.expect(cmdHistoryResult, seq, 10*time.Second)
	if f == nil {
		return &gatewayv1.HistoryResult{}
	}
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fail("拉历史返回错误 %v: %s", e.GetCode(), e.GetMsg())
		return &gatewayv1.HistoryResult{}
	}
	var r gatewayv1.HistoryResult
	if err := proto.Unmarshal(f.Payload, &r); err != nil {
		fail("解 HistoryResult: %v", err)
	}
	return &r
}

// historyUntil 反复拉到条数够为止。
//
// 落库和推送是两个独立的消费者(store / pusher),它们并行地读同一个
// kafka-seq —— 客户端收到推送时,那条消息不一定已经写进 conv_msg。
// 这个等待不是测试的妥协,而是这条异步链路的真实性质:客户端拉历史时
// 也必须能容忍「刚收到的消息还没出现在历史里」。
func (c *client) historyUntil(conv string, want int, timeout time.Duration) *gatewayv1.HistoryResult {
	deadline := time.Now().Add(timeout)
	var last *gatewayv1.HistoryResult
	for {
		last = c.history(&gatewayv1.HistoryRequest{Conv: conv, Limit: 50})
		if len(last.GetMsgs()) >= want || time.Now().After(deadline) {
			return last
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *client) historyErr(req *gatewayv1.HistoryRequest) gatewayv1.ErrorCode {
	seq := c.send(cmdHistory, mustMarshal(req))
	f := c.expect(cmdError, seq, 10*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("拉历史期望错误帧,拿到 cmd=%v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

// revoke 撤回一条消息,返回**撤回记录自己**的 seq。
func (c *client) revoke(conv, cmid string, target int64) (int64, bool) {
	seq := c.send(cmdRevoke, mustMarshal(&gatewayv1.RevokeRequest{
		Conv: conv, Cmid: cmid, TargetSeq: target,
	}))
	f := c.expect(cmdRevokeAck, seq, 10*time.Second)
	if f == nil {
		fatal("revoke", fmt.Errorf("no ack"))
	}
	// 错误帧也会被 matchReq 收下(它是这次请求的应答)。不显式判一下,
	// proto.Unmarshal 会把它当成「一堆未知字段」解成空 ack —— seq 静默变成
	// 0,断言看起来还在跑,其实什么都没验。
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fatal("revoke", fmt.Errorf("error frame: %v %s", e.GetCode(), e.GetMsg()))
	}
	var ack gatewayv1.RevokeAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		fatal("decode RevokeAck", err)
	}
	return ack.Seq, ack.Dup
}

// revokeErr 撤回一条本该被拒的消息,返回错误码。
func (c *client) revokeErr(conv, cmid string, target int64) gatewayv1.ErrorCode {
	seq := c.send(cmdRevoke, mustMarshal(&gatewayv1.RevokeRequest{
		Conv: conv, Cmid: cmid, TargetSeq: target,
	}))
	f := c.expect(cmdError, seq, 10*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("撤回期望错误帧,拿到 cmd=%v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

// ---- 以下方法给 multi 套件用:崩溃场景里「失败」经常是预期行为, ----
// ---- 不能像主套件那样直接 fail + 退出。                      ----

// tryExpect 与 expect 相同,但超时/断连返回 nil 而不是 fail。
func (c *client) tryExpect(cmd uint16, seq uint32, timeout time.Duration) *gwx.Frame {
	match := matchReq(cmd, seq)
	if f := c.takePending(match); f != nil {
		return f
	}
	deadline := time.Now().Add(timeout)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			return nil
		}
		select {
		case f := <-c.in:
			if match(f) {
				return f
			}
			c.stash(f)
		case <-time.After(remain):
			return nil
		case <-c.dead:
			return nil
		}
	}
}

// sendMsgE 是 sendMsg 的非致命版:轮询重发场景里,超时是要重试的,
// 不是要退出的。
func (c *client) sendMsgE(conv, cmid string, text []byte) (int64, error) {
	rseq := c.send(cmdSend, mustMarshal(&gatewayv1.SendRequest{
		Conv: conv, Cmid: cmid, Body: textBody(text),
	}))
	f := c.tryExpect(cmdSendAck, rseq, 6*time.Second)
	if f == nil {
		return 0, fmt.Errorf("send %s: no ack", cmid)
	}
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		return 0, fmt.Errorf("send %s: error %v %s", cmid, e.GetCode(), e.GetMsg())
	}
	var ack gatewayv1.SendAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		return 0, fmt.Errorf("send %s: %v", cmid, err)
	}
	return ack.Seq, nil
}

// tryExpectPush 是 expectPush 的非致命版。
func (c *client) tryExpectPush(conv string, timeout time.Duration) *gatewayv1.Push {
	isPush := func(f *gwx.Frame) bool {
		if f.Cmd != cmdPush {
			return false
		}
		var p gatewayv1.Push
		return proto.Unmarshal(f.Payload, &p) == nil && p.GetConv() == conv
	}
	if f := c.takePending(isPush); f != nil {
		var p gatewayv1.Push
		if err := proto.Unmarshal(f.Payload, &p); err != nil {
			return &gatewayv1.Push{}
		}
		return &p
	}
	deadline := time.Now().Add(timeout)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			return nil
		}
		select {
		case f := <-c.in:
			if isPush(f) {
				var p gatewayv1.Push
				if err := proto.Unmarshal(f.Payload, &p); err != nil {
					return &gatewayv1.Push{}
				}
				return &p
			}
			c.stash(f)
		case <-time.After(remain):
			return nil
		case <-c.dead:
			return nil
		}
	}
}

// expectDead 等连接断开。崩溃场景里「连接死了」是预期,不是 fail。
func (c *client) expectDead(timeout time.Duration) bool {
	select {
	case <-c.dead:
		return true
	case <-time.After(timeout):
		return false
	}
}

// hasPush 检查缓存里是否已经有某条推送(查重用)。
func (c *client) hasPush(conv string, seq int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, f := range c.pending {
		if f.Cmd != cmdPush {
			continue
		}
		var p gatewayv1.Push
		if proto.Unmarshal(f.Payload, &p) == nil && p.GetConv() == conv && p.GetSeq() == seq {
			return true
		}
	}
	return false
}

func mustMarshal(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	if err != nil {
		fatal("marshal", err)
	}
	return b
}

// createExport 建一个冷读导出任务。
func (c *client) createExport(req *gatewayv1.ExportCreateRequest) *historyv1.ExportTask {
	seq := c.send(cmdExportCreate, mustMarshal(req))
	f := c.expect(cmdExportCreateResult, seq, 10*time.Second)
	if f == nil {
		return &historyv1.ExportTask{}
	}
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fail("建导出任务返回错误 %v: %s", e.GetCode(), e.GetMsg())
		return &historyv1.ExportTask{}
	}
	var r gatewayv1.ExportCreateResult
	if err := proto.Unmarshal(f.Payload, &r); err != nil {
		fail("解 ExportCreateResult: %v", err)
	}
	return r.GetTask()
}

// getExport 查任务状态;refresh=true 时顺带重签下载令牌。
func (c *client) getExport(taskID string, refresh bool) *historyv1.ExportTask {
	seq := c.send(cmdExportGet, mustMarshal(&gatewayv1.ExportGetRequest{TaskId: taskID, Refresh: refresh}))
	f := c.expect(cmdExportGetResult, seq, 10*time.Second)
	if f == nil {
		return &historyv1.ExportTask{}
	}
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fail("查导出任务返回错误 %v: %s", e.GetCode(), e.GetMsg())
		return &historyv1.ExportTask{}
	}
	var r gatewayv1.ExportGetResult
	if err := proto.Unmarshal(f.Payload, &r); err != nil {
		fail("解 ExportGetResult: %v", err)
	}
	return r.GetTask()
}

// createExportErr 建任务并期望一个错误码。
func (c *client) createExportErr(req *gatewayv1.ExportCreateRequest) gatewayv1.ErrorCode {
	seq := c.send(cmdExportCreate, mustMarshal(req))
	f := c.expect(cmdError, seq, 10*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("建导出任务期望错误帧,拿到 %v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

// waitExport 轮询到任务进入终态。
func (c *client) waitExport(taskID string, timeout time.Duration) *historyv1.ExportTask {
	deadline := time.Now().Add(timeout)
	for {
		tk := c.getExport(taskID, false)
		switch tk.GetStatus() {
		case historyv1.ExportStatus_EXPORT_STATUS_READY, historyv1.ExportStatus_EXPORT_STATUS_FAILED:
			return tk
		}
		if time.Now().After(deadline) {
			fail("等导出任务 %s 超时,最后状态 %v", taskID, tk.GetStatus())
			return tk
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// expectNoPush 在一段时间内持续观察,确认没有收到该会话的用户消息推送。
//
// 与 hasPush 的区别:那个只看 pending 里现成的帧,而帧要等 expect 系列
// 调用才会从 channel 搬进 pending。要断言「没收到」,必须主动把这段时间
// 内到达的帧都抽出来看一遍 —— 抽出来的存进 pending,不影响后续断言。
//
// 只看 kind="" 的用户消息:退群事件本身是该收到的(客户端要显示「你已
// 退出群聊」),那是另一条断言。
func (c *client) expectNoPush(conv string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for {
		remain := time.Until(deadline)
		if remain <= 0 {
			return true
		}
		select {
		case f := <-c.in:
			if f.Cmd == cmdPush {
				var p gatewayv1.Push
				if proto.Unmarshal(f.Payload, &p) == nil && p.GetConv() == conv && p.GetKind() == "" {
					return false
				}
			}
			c.stash(f)
		case <-time.After(remain):
			return true
		case <-c.dead:
			return true
		}
	}
}

// textBody 把文本包成 Content 的线格式。
//
// SendRequest.body 现在是 Content,不是裸文本 —— 服务端要解它才能做内容校验
// (空文本、长度上限)。客户端做错这一步会收到 BAD_REQUEST,而不是业务拒绝。
func textBody(text []byte) []byte {
	b, err := proto.Marshal(&msgv1.Content{
		Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: string(text)}},
	})
	if err != nil {
		fatal("marshal content", err)
	}
	return b
}

// textOf 从 Content 线格式里取出文本。非文本内容返回空串。
func textOf(b []byte) string {
	var c msgv1.Content
	if err := proto.Unmarshal(b, &c); err != nil {
		return ""
	}
	return c.GetText().GetText()
}

// sendMsgRaw 发任意 Content,给「不能是文本」的用例用 —— 比如测帧预算截断时
// 要发 20KB,而文本有 4000 rune 的上限。
func (c *client) sendMsgRaw(conv, cmid string, content *msgv1.Content) int64 {
	body, err := proto.Marshal(content)
	if err != nil {
		fatal("marshal content", err)
	}
	seq := c.send(cmdSend, mustMarshal(&gatewayv1.SendRequest{
		Conv: conv, Cmid: cmid, Body: body,
	}))
	f := c.expect(cmdSendAck, seq, 10*time.Second)
	if f == nil {
		fatal("sendRaw", fmt.Errorf("no ack"))
	}
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fatal("sendRaw", fmt.Errorf("error frame: %v %s", e.GetCode(), e.GetMsg()))
	}
	var ack gatewayv1.SendAck
	if err := proto.Unmarshal(f.Payload, &ack); err != nil {
		fatal("decode SendAck", err)
	}
	return ack.Seq
}

// drain 丢掉 d 之内到达的所有帧。
//
// 建群与加人会往客户端推事件,而这一节断言的是「之后发的那条消息」。
// 不丢掉的话,expectPush 会先拿到建群事件 —— 它的 conv 也是同一个,
// 于是断言看起来在跑,验的却是另一条记录。
func (c *client) drain(d time.Duration) {
	deadline := time.After(d)
	for {
		select {
		case <-c.in:
		case <-deadline:
			return
		case <-c.dead:
			return
		}
	}
}

// getExportErr 查/重签任务并期望一个错误码。与 getExport 分开而不是
// 给它加一个 want error 参数:失败路径要么断言错误码、要么断言任务内容,
// 混在一个返回值里会让「拿到空任务」和「拿到错误」看起来一样。
func (c *client) getExportErr(taskID string, refresh bool) gatewayv1.ErrorCode {
	seq := c.send(cmdExportGet, mustMarshal(&gatewayv1.ExportGetRequest{TaskId: taskID, Refresh: refresh}))
	f := c.expect(cmdError, seq, 10*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("查导出任务期望错误帧,拿到 %v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

// ---- 会话管理协议(CMD_CONV_OP) ----

// convOp 发一个会话管理操作,断言它被受理(Result)。
//
// op 参数直接用生成代码的 oneof 接口:四个操作各是一个小消息,
// 在调用点构造比在这里拆字段干净。
func (c *client) convOp(req *gatewayv1.ConvOpRequest) {
	seq := c.send(cmdConvOp, mustMarshal(req))
	f := c.expect(cmdConvOpResult, seq, 5*time.Second)
	if f == nil {
		fatal("convOp", fmt.Errorf("no result"))
	}
	if f.Cmd == cmdError {
		var e gatewayv1.Error
		_ = proto.Unmarshal(f.Payload, &e)
		fatal("convOp", fmt.Errorf("error frame: %v %s", e.GetCode(), e.GetMsg()))
	}
}

// convOpErr 发一个操作并期望被拒,返回错误码。与 convOp 分开的理由同
// auth/authErr:成功与失败的断言目标不同,混在一起会让「空 Result」和
// 「错误帧」看起来一样。
func (c *client) convOpErr(req *gatewayv1.ConvOpRequest) gatewayv1.ErrorCode {
	seq := c.send(cmdConvOp, mustMarshal(req))
	f := c.expect(cmdError, seq, 5*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("convOp 期望错误帧,拿到 cmd=%v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}

// expectConvEvent 等一条 conv_event 推送并解出内容。
//
// 只按 kind 匹配(事件没有业务关联键);调用方断言 type/actor/target。
func (c *client) expectConvEvent(conv string, d time.Duration) *convv1.ConvEvent {
	p := c.expectPushKind(conv, "conv_event", d)
	var ce convv1.ConvEvent
	if err := proto.Unmarshal(p.GetBody(), &ce); err != nil {
		fail("解 ConvEvent: %v", err)
		return &convv1.ConvEvent{}
	}
	return &ce
}

// ---- 群成员 / 用户资料(2026-11-26 新增的客户端命令) ----

// convMembers 拉群成员列表。
func (c *client) convMembers(conv string, includeLeft bool) *gatewayv1.ConvMembersResult {
	seq := c.send(cmdConvMembers, mustMarshal(&gatewayv1.ConvMembersRequest{
		Conv:        conv,
		IncludeLeft: includeLeft,
	}))
	f := c.expect(cmdConvMembersResult, seq, 5*time.Second)
	if f == nil || f.Cmd != cmdConvMembersResult {
		fail("convMembers: 没有拿到 ConvMembersResult(cmd=%v)", f)
		return &gatewayv1.ConvMembersResult{}
	}
	var out gatewayv1.ConvMembersResult
	if err := proto.Unmarshal(f.Payload, &out); err != nil {
		fail("解 ConvMembersResult: %v", err)
	}
	return &out
}

// convMembersErr 拉成员列表并期望被拒。
func (c *client) convMembersErr(conv string) gatewayv1.ErrorCode {
	seq := c.send(cmdConvMembers, mustMarshal(&gatewayv1.ConvMembersRequest{Conv: conv}))
	f := c.expect(cmdError, seq, 5*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("convMembers 期望错误帧,拿到 cmd=%v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	_ = proto.Unmarshal(f.Payload, &e)
	return e.Code
}

// profiles 批量查用户资料。
func (c *client) profiles(uids []int64) *gatewayv1.ProfilesResult {
	seq := c.send(cmdProfiles, mustMarshal(&gatewayv1.ProfilesRequest{Uids: uids}))
	f := c.expect(cmdProfilesResult, seq, 5*time.Second)
	if f == nil || f.Cmd != cmdProfilesResult {
		fail("profiles: 没有拿到 ProfilesResult(cmd=%v)", f)
		return &gatewayv1.ProfilesResult{}
	}
	var out gatewayv1.ProfilesResult
	if err := proto.Unmarshal(f.Payload, &out); err != nil {
		fail("解 ProfilesResult: %v", err)
	}
	return &out
}

// sendMsgErr 发消息并期望被拒,返回业务错误码。
func (c *client) sendMsgErr(conv, cmid string, text []byte) gatewayv1.ErrorCode {
	seq := c.send(cmdSend, mustMarshal(&gatewayv1.SendRequest{
		Conv: conv, Cmid: cmid, Body: textBody(text),
	}))
	f := c.expect(cmdError, seq, 10*time.Second)
	if f == nil || f.Cmd != cmdError {
		fail("发消息期望错误帧,拿到 cmd=%v", f)
		return gatewayv1.ErrorCode_ERROR_CODE_UNSPECIFIED
	}
	var e gatewayv1.Error
	if err := proto.Unmarshal(f.Payload, &e); err != nil {
		fail("解 Error: %v", err)
	}
	return e.Code
}
