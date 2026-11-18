package ingress

import (
	"context"
	"fmt"
	"strings"
	"unicode/utf8"

	ingressv1 "github.com/plsenp/linkx/proto/linkx/ingress/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

// DefaultMaxTextRunes 是单条文本消息的字数上限。
//
// 4000 是个经验值:再长已经不是聊天而是文章,而客户端输入框、推送摘要、
// 会话列表预览都假设正文是「一段话」。真要发长文应该走 File 或 Card ——
// 那两种类型不会把整段正文塞进每次推送。
const DefaultMaxTextRunes = 4000

// ContentRules 校验正文本身的形状,实现 Validator。
//
// 它与 Rules 分开:Rules 判「谁能发」,ContentRules 判「发的东西合不合规」。
// 拆开的理由是依赖完全不同 —— Rules 要查 PG(成员、封禁),ContentRules
// 只读内存里的 content,没有 IO。
//
// 这里只能放 O(n) 且常数极小的规则。外部审核服务(AI/人工,10-100ms)不能放
// 在这条路径上:它抖动会把「审核挂了」变成「消息发不出去」。那一层的处置手段
// 是事后撤回,见 BUSINESS.md 4.1 的 L2。
type ContentRules struct {
	// MaxTextRunes 为 0 时用 DefaultMaxTextRunes。
	MaxTextRunes int
}

func (r *ContentRules) maxText() int {
	if r.MaxTextRunes <= 0 {
		return DefaultMaxTextRunes
	}
	return r.MaxTextRunes
}

// Validate 实现 Validator。
//
// 只检查文本。图片/文件/位置目前没有可判定的服务端规则(大小与格式属于上传
// 服务,IM 只存 URL);Custom 是业务自定义内容,骨架不解,也就不判 —— 这是
// BUSINESS.md 4.1 里写明的契约。
func (r *ContentRules) Validate(_ context.Context, _ *ingressv1.SendRequest, content *msgv1.Content) error {
	t, ok := content.GetBody().(*msgv1.Content_Text)
	if !ok {
		return nil
	}
	text := t.Text.GetText()

	// 纯空白等同于空。用户按一串空格再发送,客户端本该拦住,但拦在服务端
	// 比让每个客户端各写一遍可靠。
	if strings.TrimSpace(text) == "" {
		return reject(ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED, "text is empty")
	}

	// 按 rune 计数而不是字节:中文一个字 3 字节,按字节算会让中文用户的上限
	// 变成英文用户的三分之一。
	if n := utf8.RuneCountInString(text); n > r.maxText() {
		return reject(ingressv1.BusiCode_BUSI_CODE_CONTENT_REJECTED,
			fmt.Sprintf("text is %d runes, limit is %d", n, r.maxText()))
	}
	return nil
}
