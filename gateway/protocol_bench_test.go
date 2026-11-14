package gateway

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"testing"
)

// 典型 IM 文本消息:130 字节正文,约 13 字符的会话 ID。
var benchBody = bytes.Repeat([]byte("hello world. "), 10)

func benchReq() sendRequest {
	return sendRequest{
		Conv: "conv-7f3a9c2e",
		Cmid: "c-8f2b1a4d-0001",
		Body: benchBody,
	}
}

// frameHeaderBytes 是 LengthField v2 的定长前缀(默认 CmdSize=1/SeqSize=4):
// 4B 总长 + 1B version + 1B cmd + 4B seq + 1B extLen。
const frameHeaderBytes = 11

func TestProtocolWireSize(t *testing.T) {
	req := benchReq()
	j, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	c := encodeCompact(req)
	t.Logf("body=%d B", len(req.Body))
	t.Logf("json payload    = %4d B (+%2d 帧头) = %4d", len(j), frameHeaderBytes, len(j)+frameHeaderBytes)
	t.Logf("compact payload = %4d B (+%2d 帧头) = %4d", len(c), frameHeaderBytes, len(c)+frameHeaderBytes)
	t.Logf("compact 省 %.1f%%", 100*(1-float64(len(c))/float64(len(j))))
}

// encodeCompact 是对照实现:不内嵌 base64,元数据与 body 各带 uvarint 长度前缀。
// 只用于量化,不接入线上——紧凑格式要求客户端手写编解码,JSON 是语言内置的。
func encodeCompact(r sendRequest) []byte {
	buf := make([]byte, 0, 3+len(r.Conv)+len(r.Cmid)+len(r.Body))
	buf = binary.AppendUvarint(buf, uint64(len(r.Conv)))
	buf = append(buf, r.Conv...)
	buf = binary.AppendUvarint(buf, uint64(len(r.Cmid)))
	buf = append(buf, r.Cmid...)
	buf = binary.AppendUvarint(buf, uint64(len(r.Body)))
	buf = append(buf, r.Body...)
	return buf
}

func BenchmarkPayloadJSONEncode(b *testing.B) {
	req := benchReq()
	b.ReportAllocs()
	b.SetBytes(int64(len(req.Body)))
	for i := 0; i < b.N; i++ {
		if _, err := json.Marshal(req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPayloadJSONDecode(b *testing.B) {
	raw, err := json.Marshal(benchReq())
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var req sendRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPayloadCompactEncode(b *testing.B) {
	req := benchReq()
	b.ReportAllocs()
	b.SetBytes(int64(len(req.Body)))
	for i := 0; i < b.N; i++ {
		_ = encodeCompact(req)
	}
}
