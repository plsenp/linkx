package deliver

import (
	"errors"
	"testing"
)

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

// TestReceiptSubjectWireValue 固化已读回执的 NATS subject。
//
// 它是发布端(core/ingress 内的 read 服务)与订阅端(pusher,形态 B 是独立
// 进程)之间唯一的一次握手。改动它等于让正在运行的旧 pusher 收不到新
// ingress 发布的回执(或反过来)—— 表现是「对方已读」永远不更新,没有
// 任何报错。滚动发布期间新旧版本共存,所以这个值必须保持稳定。
func TestReceiptSubjectWireValue(t *testing.T) {
	if ReceiptSubject != "linkx.read.receipt" {
		t.Fatalf("ReceiptSubject = %q, want \"linkx.read.receipt\": this value is on the wire "+
			"(NATS subject shared by publisher and subscriber)", ReceiptSubject)
	}
}

// TestNotWrittenClassification 固化「确定未写」的分类语义。
//
// 它是网关「保持连接 vs 断连」判断的输入,分类错会让校验组件的一次抖动
// 放大成重连风暴(把未写当已写),或让客户端在可能已写时立即重试
// (靠去重兜底,但多一次无效投递)。
func TestNotWrittenClassification(t *testing.T) {
	if NotWritten(nil) != nil {
		t.Fatal("NotWritten(nil) must be nil")
	}
	if IsNotWritten(nil) {
		t.Fatal("nil is not a not-written error")
	}

	base := errors.New("nats disconnected")
	err := NotWritten(base)
	if !IsNotWritten(err) {
		t.Fatal("wrapped error must be classified as not-written")
	}
	if !errors.Is(err, base) {
		t.Fatal("not-written wrapper must keep the cause unwrap-able")
	}
	if err.Error() != base.Error() {
		t.Fatalf("Error() = %q, want %q", err.Error(), base.Error())
	}

	// 普通错误默认按「可能已写」处理:不知道就别当安全。
	if IsNotWritten(base) {
		t.Fatal("a plain error must not be classified as not-written")
	}
}
