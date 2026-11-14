package gateway

import (
	"bytes"
	"encoding/binary"
	"testing"

	"google.golang.org/protobuf/proto"

	gatewayv1 "github.com/plsenp/linkx/gen/linkx/gateway/v1"
)

// 典型 IM 文本消息:130 字节正文,约 13 字符的会话 ID。
var benchBody = bytes.Repeat([]byte("hello world. "), 10)

func benchReq() *gatewayv1.SendRequest {
	return &gatewayv1.SendRequest{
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
	pb, err := proto.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	c := encodeCompact(req)
	t.Logf("body=%d B", len(req.Body))
	t.Logf("protobuf payload = %4d B (+%2d 帧头) = %4d", len(pb), frameHeaderBytes, len(pb)+frameHeaderBytes)
	t.Logf("compact  payload = %4d B (+%2d 帧头) = %4d", len(c), frameHeaderBytes, len(c)+frameHeaderBytes)
	t.Logf("protobuf 相对 compact 多 %.1f%%(字段 tag 的开销)",
		100*(float64(len(pb))/float64(len(c))-1))
}

// encodeCompact 是长度前缀 + 裸 body 的对照实现,只用于量化。
// 它比 protobuf 省 3 字节(没有字段 tag),代价是没有字段名、演进只能靠版本号;
// protobuf 用 varint tag 换来了加字段不破坏旧客户端,这 3 字节是值得的。
func encodeCompact(r *gatewayv1.SendRequest) []byte {
	buf := make([]byte, 0, 3+len(r.Conv)+len(r.Cmid)+len(r.Body))
	buf = binary.AppendUvarint(buf, uint64(len(r.Conv)))
	buf = append(buf, r.Conv...)
	buf = binary.AppendUvarint(buf, uint64(len(r.Cmid)))
	buf = append(buf, r.Cmid...)
	buf = binary.AppendUvarint(buf, uint64(len(r.Body)))
	buf = append(buf, r.Body...)
	return buf
}

func BenchmarkPayloadProtoEncode(b *testing.B) {
	req := benchReq()
	b.ReportAllocs()
	b.SetBytes(int64(len(req.Body)))
	for i := 0; i < b.N; i++ {
		if _, err := proto.Marshal(req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPayloadProtoDecode(b *testing.B) {
	raw, err := proto.Marshal(benchReq())
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var req gatewayv1.SendRequest
		if err := proto.Unmarshal(raw, &req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkPayloadProtoDecodeReuse(b *testing.B) {
	// 复用 message:网关侧是长连接,可以按连接池化 request 对象。
	raw, err := proto.Marshal(benchReq())
	if err != nil {
		b.Fatal(err)
	}
	var req gatewayv1.SendRequest
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req.Reset()
		if err := proto.Unmarshal(raw, &req); err != nil {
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
