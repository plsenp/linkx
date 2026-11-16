package deliver

import "testing"

// TestKindConvEventWireValue 固化 KindConvEvent 的字面值。
//
// 它同时出现在两处线上格式里:kafka 记录(以及 kafka-seq)的 kind header,
// 和下行 Push.kind 字段。改这个常量等于改协议 —— 客户端会按它决定把 body
// 当用户内容还是 ConvEvent 解析,老客户端不认识新值就只能丢弃整条消息。
//
// 这个测试的存在意义是让「改名字」变成一次有意识的决定,而不是顺手重命名。
func TestKindConvEventWireValue(t *testing.T) {
	if KindConvEvent != "conv_event" {
		t.Fatalf("KindConvEvent = %q, want \"conv_event\": this value is on the wire "+
			"(kafka kind header + Push.kind), changing it breaks old clients", KindConvEvent)
	}
}
