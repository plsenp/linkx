package main

// 黄金帧规格的生成器与校验器。
//
// sdk/spec/frames.txt 是**语言无关的线上字节基准**:服务端(gwx codec)、
// Rust SDK(linkx-core)、Web(wasm)三个实现都要能对同一份文件做
// "decode == 字段 且 encode == 原始字节"。
//
// 这里用 gwx 的 LengthField v2 生成基准,配置**必须**与网关一致:
// version=2、cmd 1 字节、seq 4 字节、MaxPayload=64KB
// (见 internal/gateway/server.go 的装配)。
//
// 重新生成:UPDATE_GOLDEN=1 go test ./e2e -run TestWireGoldenGenerate
// 校验:go test ./e2e -run TestWireGolden

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/plsenp/gwx/transport"
	"github.com/plsenp/gwx/transport/codec"
	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

const wireSpecPath = "../sdk/spec/frames.txt"

func gatewayCodec(t *testing.T) *codec.LengthField {
	t.Helper()
	cd, err := codec.NewLengthField(codec.LengthFieldConfig{
		MaxPayload: 64 << 10,
		CmdSize:    1,
		SeqSize:    4,
	})
	if err != nil {
		t.Fatalf("NewLengthField: %v", err)
	}
	return cd
}

type wireVec struct {
	name    string
	cmd     uint16
	seq     uint32
	ext     []byte
	payload []byte
}

func specMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	if err != nil {
		t.Fatalf("marshal %T: %v", m, err)
	}
	return b
}

func vectors(t *testing.T) []wireVec {
	t.Helper()
	text := &msgv1.Content{Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: "hello 世界"}}}
	return []wireVec{
		{
			name: "auth_request", cmd: uint16(gatewayv1.Cmd_CMD_AUTH),
			payload: specMarshal(t, &gatewayv1.AuthRequest{Token: "t-1", Device: "ios", Proto: 2}),
		},
		{
			name: "auth_ok", cmd: uint16(gatewayv1.Cmd_CMD_AUTH_OK),
			payload: specMarshal(t, &gatewayv1.AuthOK{Uid: 42}),
		},
		{
			name: "send_request", cmd: uint16(gatewayv1.Cmd_CMD_SEND), seq: 1,
			payload: specMarshal(t, &gatewayv1.SendRequest{Conv: "c1", Cmid: "cm-1", Body: specMarshal(t, text)}),
		},
		{
			name: "send_ack", cmd: uint16(gatewayv1.Cmd_CMD_SEND_ACK), seq: 1,
			payload: specMarshal(t, &gatewayv1.SendAck{Cmid: "cm-1", Seq: 12, Dup: false}),
		},
		{
			name: "error", cmd: uint16(gatewayv1.Cmd_CMD_ERROR), seq: 1,
			payload: specMarshal(t, &gatewayv1.Error{Code: gatewayv1.ErrorCode_ERROR_CODE_TIMEOUT, Msg: "wait seq timeout"}),
		},
		{
			name: "push_text", cmd: uint16(gatewayv1.Cmd_CMD_PUSH),
			payload: specMarshal(t, &gatewayv1.Push{
				Conv: "c1", Seq: 12, Body: specMarshal(t, text), Sender: "42", Ts: 1700000000123,
			}),
		},
		{
			name: "kick", cmd: uint16(gatewayv1.Cmd_CMD_KICK),
			payload: specMarshal(t, &gatewayv1.Kick{Reason: "another device logged in"}),
		},
		{
			name: "revoke_request", cmd: uint16(gatewayv1.Cmd_CMD_REVOKE), seq: 2,
			payload: specMarshal(t, &gatewayv1.RevokeRequest{Conv: "c1", Cmid: "cm-2", TargetSeq: 12}),
		},
		{
			name: "read_request", cmd: uint16(gatewayv1.Cmd_CMD_READ), seq: 3,
			payload: specMarshal(t, &gatewayv1.ReadRequest{Conv: "c1", Seq: 12}),
		},
		// 边界向量:空 payload / 最大 cmd / 最大 seq / 扩展区 / 大 payload。
		{name: "ping_empty_payload", cmd: uint16(gatewayv1.Cmd_CMD_PING)},
		{name: "cmd_max_empty_payload", cmd: 255},
		{name: "seq_max", cmd: uint16(gatewayv1.Cmd_CMD_PONG), seq: math.MaxUint32},
		{
			name: "ext_shard_key", cmd: uint16(gatewayv1.Cmd_CMD_SEND), seq: 4,
			ext:     []byte{0x01, 0x04, 'c', '-', '4', '2'}, // TLV: type=1(分片键), len=4, "c-42"
			payload: []byte{0xde, 0xad, 0xbe, 0xef},
		},
		{
			name: "one_byte_payload", cmd: uint16(gatewayv1.Cmd_CMD_PING),
			payload: []byte{0x00},
		},
		{
			name: "large_payload", cmd: 99,
			payload: largePayload(60000),
		},
	}
}

// largePayload 生成确定性的大 payload(不落盘随机数据,任何实现都能复现)。
func largePayload(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31 + 7)
	}
	return b
}

func encode(t *testing.T, cd *codec.LengthField, v wireVec) []byte {
	t.Helper()
	frame, err := cd.Encode(&transport.Frame{Cmd: v.cmd, Seq: v.seq, Ext: v.ext, Payload: v.payload})
	if err != nil {
		t.Fatalf("encode %s: %v", v.name, err)
	}
	return frame
}

func writeGolden(t *testing.T) {
	t.Helper()
	cd := gatewayCodec(t)
	var b strings.Builder
	b.WriteString("# LengthField v2 黄金帧:version=2 cmd=1B seq=4B MaxPayload=64KB(与网关装配一致)\n")
	b.WriteString("# 格式:name version cmd seq ext_hex payload_hex frame_hex,空字节用 '-' 表示\n")
	for _, v := range vectors(t) {
		frame := encode(t, cd, v)
		fmt.Fprintf(&b, "%s %d %d %d %s %s %s\n",
			v.name, 2, v.cmd, v.seq, hexOrDash(v.ext), hexOrDash(v.payload), hex.EncodeToString(frame))
	}
	if err := os.MkdirAll(filepath.Dir(wireSpecPath), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(wireSpecPath, []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write %s: %v", wireSpecPath, err)
	}
	t.Logf("wrote %s", wireSpecPath)
}

func hexOrDash(b []byte) string {
	if len(b) == 0 {
		return "-"
	}
	return hex.EncodeToString(b)
}

// TestWireGoldenGenerate 只在需要刷新基准时跑,避免 CI 偷偷改基准。
func TestWireGoldenGenerate(t *testing.T) {
	if os.Getenv("UPDATE_GOLDEN") != "1" {
		t.Skip("set UPDATE_GOLDEN=1 to regenerate sdk/spec/frames.txt")
	}
	writeGolden(t)
}

// TestWireGolden 校验 gwx 编解码器与基准一致。它同时是"网关一侧"的对拍:
// Rust/wasm 实现只要也通过同一份文件,三个实现就被钉在同样的字节上。
func TestWireGolden(t *testing.T) {
	f, err := os.Open(wireSpecPath)
	if err != nil {
		t.Fatalf("open %s: %v(先跑 UPDATE_GOLDEN=1 生成)", wireSpecPath, err)
	}
	defer f.Close()

	cd := gatewayCodec(t)
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64<<10), 4<<20)
	n := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 7 {
			t.Fatalf("bad line %d: want 7 fields, got %d: %q", n+1, len(fields), line)
		}
		var (
			version int
			cmd     uint16
			seq     uint32
		)
		if _, err := fmt.Sscanf(fields[1], "%d", &version); err != nil {
			t.Fatalf("bad version %q: %v", fields[1], err)
		}
		if version != 2 {
			t.Fatalf("%s: spec version %d, gateway is v2", fields[0], version)
		}
		if _, err := fmt.Sscanf(fields[2], "%d", &cmd); err != nil {
			t.Fatalf("bad cmd %q: %v", fields[2], err)
		}
		seq64, err := parseUint32(fields[3])
		if err != nil {
			t.Fatalf("bad seq %q: %v", fields[3], err)
		}
		seq = seq64
		ext, payload, frame, err := decodeHexFields(fields[4], fields[5], fields[6])
		if err != nil {
			t.Fatalf("%s: %v", fields[0], err)
		}

		got, used, err := cd.Decode(frame)
		if err != nil {
			t.Fatalf("%s: decode: %v", fields[0], err)
		}
		if used != len(frame) {
			t.Fatalf("%s: consumed %d, frame %d bytes", fields[0], used, len(frame))
		}
		if got.Cmd != cmd || got.Seq != seq {
			t.Fatalf("%s: decoded cmd/seq = %d/%d, want %d/%d", fields[0], got.Cmd, got.Seq, cmd, seq)
		}
		if string(got.Ext) != string(ext) {
			t.Fatalf("%s: decoded ext = %x, want %x", fields[0], got.Ext, ext)
		}
		if string(got.Payload) != string(payload) {
			t.Fatalf("%s: decoded payload = %d bytes, want %d bytes", fields[0], len(got.Payload), len(payload))
		}
		enc, err := cd.Encode(&transport.Frame{Cmd: got.Cmd, Seq: got.Seq, Ext: got.Ext, Payload: got.Payload})
		if err != nil {
			t.Fatalf("%s: encode: %v", fields[0], err)
		}
		if string(enc) != string(frame) {
			t.Fatalf("%s: re-encode mismatch\n got %x\nwant %x", fields[0], enc, frame)
		}
		n++
	}
	if err := sc.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if n < 10 {
		t.Fatalf("only %d vectors; spec looks truncated", n)
	}
	t.Logf("verified %d golden frames", n)
}

func parseUint32(s string) (uint32, error) {
	var v uint64
	if _, err := fmt.Sscanf(s, "%d", &v); err != nil {
		return 0, err
	}
	if v > math.MaxUint32 {
		return 0, fmt.Errorf("out of uint32 range")
	}
	return uint32(v), nil
}

func decodeHexFields(extS, payloadS, frameS string) (ext, payload, frame []byte, err error) {
	decode := func(name, s string) ([]byte, error) {
		if s == "-" {
			return nil, nil
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("%s: %v", name, err)
		}
		return b, nil
	}
	if ext, err = decode("ext", extS); err != nil {
		return
	}
	if payload, err = decode("payload", payloadS); err != nil {
		return
	}
	frame, err = decode("frame", frameS)
	return
}
