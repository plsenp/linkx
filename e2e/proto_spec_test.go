package main

// protobuf 黄金消息:Go(网关/服务端)序列化的字节,作为 Rust 适配层的对拍基准。
//
// 与 frames.txt 的关系:frames 钉"帧头 + 字节";messages 钉"payload 的 protobuf
// 编码"。两边都过,Rust 适配层与 Go 服务端就在线上字节级别一致。
//
// 重新生成:UPDATE_MESSAGES=1 go test ./e2e -run TestProtoGoldenGenerate

import (
	"bufio"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/proto/linkx/gateway/v1"
	historyv1 "github.com/plsenp/linkx/proto/linkx/history/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

const protoSpecPath = "../sdk/spec/messages.txt"

func protoGolden(t *testing.T) map[string]proto.Message {
	t.Helper()
	text := &msgv1.Content{Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: "hello 世界"}}}
	body := mustMarshal(text)
	return map[string]proto.Message{
		"auth_request": &gatewayv1.AuthRequest{Token: "t-1", Device: "ios", Proto: 2},
		"auth_ok":      &gatewayv1.AuthOK{Uid: 42},
		"send_request": &gatewayv1.SendRequest{Conv: "c1", Cmid: "cm-1", Body: body},
		"send_ack":     &gatewayv1.SendAck{Cmid: "cm-1", Seq: 12, Dup: true},
		"error":        &gatewayv1.Error{Code: gatewayv1.ErrorCode_ERROR_CODE_TIMEOUT, Msg: "wait seq timeout"},
		"kick":         &gatewayv1.Kick{Reason: "another device logged in"},
		"push_text":    &gatewayv1.Push{Conv: "c1", Seq: 12, Body: body, Sender: "42", Ts: 1700000000123},
		"history_result": &historyv1.ListResponse{
			Msgs: []*historyv1.Message{
				{Seq: 2, Sender: 42, Body: body, Ts: 1700000000123},
				{Seq: 3, Sender: 43, Kind: "conv_event", Body: body, Ts: 1700000000456},
			},
			HasMore: true,
		},
	}
}

// 注意:ping 的 payload 是空字节,不是一条 protobuf 消息;生成/校验时特判。
func TestProtoGoldenGenerate(t *testing.T) {
	if os.Getenv("UPDATE_MESSAGES") != "1" {
		t.Skip("set UPDATE_MESSAGES=1 to regenerate sdk/spec/messages.txt")
	}
	msgs := protoGolden(t)
	names := []string{"auth_request", "auth_ok", "send_request", "send_ack", "error", "kick", "push_text", "history_result", "ping"}
	var b strings.Builder
	b.WriteString("# protobuf 黄金消息:name hex(空字节用 '-')。由 e2e/proto_spec_test.go 生成。\n")
	for _, name := range names {
		var raw []byte
		if name != "ping" {
			raw = mustMarshal(msgs[name])
		}
		hexOrDash := "-"
		if len(raw) > 0 {
			hexOrDash = hex.EncodeToString(raw)
		}
		fmt.Fprintf(&b, "%s %s\n", name, hexOrDash)
	}
	if err := os.WriteFile(protoSpecPath, []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write %s: %v", protoSpecPath, err)
	}
	t.Logf("wrote %s", protoSpecPath)
}

// 校验 Go 侧序列化结果与基准一致(改 proto 字段后这里先红)。
func TestProtoGolden(t *testing.T) {
	f, err := os.Open(protoSpecPath)
	if err != nil {
		t.Fatalf("open %s: %v(先跑 UPDATE_MESSAGES=1)", protoSpecPath, err)
	}
	defer f.Close()
	msgs := protoGolden(t)
	sc := bufio.NewScanner(f)
	n := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 2 {
			t.Fatalf("bad line: %q", line)
		}
		name := fields[0]
		want, err := hex.DecodeString(fields[1])
		if fields[1] == "-" {
			want = nil
		} else if err != nil {
			t.Fatalf("%s: bad hex: %v", name, err)
		}
		var got []byte
		if name != "ping" {
			got = mustMarshal(msgs[name])
		}
		if string(got) != string(want) {
			t.Fatalf("%s: go bytes changed; regenerate golden", name)
		}
		n++
	}
	if n < 9 {
		t.Fatalf("only %d messages", n)
	}
}
