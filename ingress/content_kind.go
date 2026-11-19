package ingress

import msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"

// Content 的分支名。配置里(caller.Entry.content)用的就是这些字符串 ——
// 它们同时是 proto 的 oneof 字段名,所以「配置里的名字」与「协议里的名字」
// 永远是同一个词,不需要一张翻译表。
//
// 常量而不是散落的字面量:把 "call" 打成 "clal" 的表现是「永远拒绝」,
// 而 fail-closed 的失败方式太安静,没有人会注意到配置写错了。
const (
	KindText     = "text"
	KindImage    = "image"
	KindFile     = "file"
	KindAudio    = "audio"
	KindVideo    = "video"
	KindLocation = "location"
	KindCard     = "card"
	KindCall     = "call"
	KindCustom   = "custom"

	// KindAny 是白名单里的通配,只对绑定了 uid 的调用方有意义。
	KindAny = "*"
)

// ContentKind 返回正文的分支名。空 Content(没有 oneof)返回空串。
//
// 不返回 error:调用方已经确认过 content.GetBody() != nil(Send 会拒),
// 这里的返回值只用于白名单比对,未知分支天然不等于任何配置项,即拒绝。
func ContentKind(c *msgv1.Content) string {
	switch c.GetBody().(type) {
	case *msgv1.Content_Text:
		return KindText
	case *msgv1.Content_Image:
		return KindImage
	case *msgv1.Content_File:
		return KindFile
	case *msgv1.Content_Audio:
		return KindAudio
	case *msgv1.Content_Video:
		return KindVideo
	case *msgv1.Content_Location:
		return KindLocation
	case *msgv1.Content_Card:
		return KindCard
	case *msgv1.Content_Call:
		return KindCall
	case *msgv1.Content_Custom:
		return KindCustom
	default:
		return ""
	}
}
