package ingress

import (
	"context"
	"strings"
	"testing"

	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

func textContent(s string) *msgv1.Content {
	return &msgv1.Content{Body: &msgv1.Content_Text{Text: &msgv1.Text{Text: s}}}
}

// 空文本与纯空白都要拒。客户端本该拦住,但拦在服务端比让每个客户端各写一遍
// 可靠 —— 而一条空消息入库之后,下游每一处都得处理它。
func TestContentRulesRejectsEmptyText(t *testing.T) {
	r := &ContentRules{}
	for _, s := range []string{"", "   ", "\n\t\n"} {
		err := r.Validate(context.Background(), Envelope{}, textContent(s))
		rej, ok := err.(*BusiRejection)
		if !ok {
			t.Fatalf("%q: err = %v, want BusiRejection", s, err)
		}
		if rej.Code != ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED {
			t.Fatalf("%q: code = %v", s, rej.Code)
		}
	}
}

// 按 rune 计数,不是字节。
//
// 这是唯一能区分两种实现的用例:MaxTextRunes=3 时,"你好"(2 rune / 6 byte)
// 必须通过,而按字节算的实现对它会报「6 > 3」。
func TestContentRulesCountsRunesNotBytes(t *testing.T) {
	r := &ContentRules{MaxTextRunes: 3}

	if err := r.Validate(context.Background(), Envelope{}, textContent("你好")); err != nil {
		t.Fatalf("2 个中文字符应当通过: %v", err)
	}
	if err := r.Validate(context.Background(), Envelope{}, textContent("你好世")); err != nil {
		t.Fatalf("3 个中文字符应当通过: %v", err)
	}
	err := r.Validate(context.Background(), Envelope{}, textContent("你好世界"))
	rej, ok := err.(*BusiRejection)
	if !ok {
		t.Fatalf("4 个中文字符应当被拒, err = %v", err)
	}
	if !strings.Contains(rej.Msg, "4 runes") {
		t.Fatalf("错误信息应当报 rune 数,得到 %q", rej.Msg)
	}
}

// 非文本内容不受这条规则约束。
//
// 图片/文件/位置没有可判定的服务端规则(大小与格式属于上传服务),
// Custom 是业务自定义 —— 骨架不解,也就不判。
func TestContentRulesSkipsNonText(t *testing.T) {
	r := &ContentRules{MaxTextRunes: 1}
	others := []*msgv1.Content{
		{Body: &msgv1.Content_Image{Image: &msgv1.Image{Url: "u"}}},
		{Body: &msgv1.Content_File{File: &msgv1.File{Url: "u", Name: "n"}}},
		{Body: &msgv1.Content_Location{Location: &msgv1.Location{Name: "n"}}},
		{Body: &msgv1.Content_Custom{Custom: &msgv1.Custom{Type: "vote", Payload: []byte("x")}}},
		{Body: &msgv1.Content_Call{Call: &msgv1.Call{CallId: "c"}}},
	}
	for _, c := range others {
		if err := r.Validate(context.Background(), Envelope{}, c); err != nil {
			t.Fatalf("%T 不该被文本规则拒: %v", c.GetBody(), err)
		}
	}
}
