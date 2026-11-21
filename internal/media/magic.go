package media

import (
	"bytes"
)

// 类型检测:只认字节,不认客户端的自报。
//
// Content-Type 请求头是不可信输入 —— curl 一行就能把它写成 image/png。
// 所以判型的唯一依据是文件内容的前若干字节(magic number),客户端
// 自报的值连参考都不参考。
//
// 附带的好处:上传方不再需要传文件名。ext 由服务端判出来,key 里带的是
// 判出来的 ext,下载方的 Content-Type 也从同一张表反推 —— 「名字撒谎」
// 这个攻击面整个消失。

// detected 是判型结果。ext 决定对象 key 的后缀,mime 决定下载时的
// Content-Type。两者来自同一张表,不可能互相矛盾。
type detected struct {
	ext  string
	mime string
}

// sig 是一条魔数规则。check 拿到的是前 512 字节(足够所有已知格式)。
type sig struct {
	ext   string
	mime  string
	check func(b []byte) bool
}

// signatures 按特异性排序:RIFF 家族(webp/wav)要先于「RIFF 通用」检查,
// ftyp 的 brand 决定 mp4/mov/m4a。实际上没有两条规则共享前缀,顺序不影响
// 结果,但按特异性排是一个防止将来加规则时踩坑的纪律。
var signatures = []sig{
	{"jpg", "image/jpeg", hasPrefix([]byte{0xFF, 0xD8, 0xFF})},
	{"png", "image/png", hasPrefix([]byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A})},
	{"gif", "image/gif", hasPrefix([]byte("GIF8"))},
	{"webp", "image/webp", riffWith("WEBP")},
	{"wav", "audio/wav", riffWith("WAVE")},
	{"mp3", "audio/mpeg", isMP3},
	{"ogg", "audio/ogg", hasPrefix([]byte("OggS"))},
	{"flac", "audio/flac", hasPrefix([]byte("fLaC"))},
	{"m4a", "audio/mp4", ftypBrand("M4A ")},
	{"mov", "video/quicktime", ftypBrand("qt  ")},
	{"mp4", "video/mp4", hasFtyp},
	{"webm", "video/webm", hasPrefix([]byte{0x1A, 0x45, 0xDF, 0xA3})},
	{"pdf", "application/pdf", hasPrefix([]byte("%PDF"))},
	{"zip", "application/zip", hasPrefix([]byte{'P', 'K', 0x03, 0x04})},
	{"gz", "application/gzip", hasPrefix([]byte{0x1F, 0x8B})},
	{"7z", "application/x-7z-compressed", hasPrefix([]byte("7z\xBC\xAF\x27\x1C"))},
	{"rar", "application/vnd.rar", hasPrefix([]byte("Rar!\x1A\x07"))},
}

// sniff 判一段头部。判不出来返回 ext=bin —— 这不是「未知但放行」的
// 空洞:kindAllows 会用它决定 image/audio/video 一律拒绝,只有 file
// 类放行(任意二进制文件是合法上传)。
func sniff(head []byte) detected {
	for _, s := range signatures {
		if s.check(head) {
			return detected{s.ext, s.mime}
		}
	}
	return detected{"bin", "application/octet-stream"}
}

// sniffByKey 从对象 key 的后缀反推 mime。下载路径不重新读对象内容:
// key 里的 ext 是上传时判出来的,对象内容此后不会变(对象存储没有
// 原地改写的操作)。
func sniffByKey(key string) detected {
	for i := len(key) - 1; i >= 0; i-- {
		if key[i] == '.' {
			ext := key[i+1:]
			for _, s := range signatures {
				if s.ext == ext {
					return detected{s.ext, s.mime}
				}
			}
			return detected{"bin", "application/octet-stream"}
		}
	}
	return detected{"bin", "application/octet-stream"}
}

// kindAllows 是「上传类别」与「判出的类型」的交验。
//
// kind=file 放行一切(包括 bin):任意文件本来就是 File 消息的定义,
// 强行要求魔数可识别会让合法的 .md/.sql 上传被拒。image/audio/video
// 则要求判出的类型确实属于该类 —— 伪装(文本报成图片、可执行文件
// 报成语音)在这里被挡下,这就是类型检测的全部目的。
func kindAllows(kind string, d detected) bool {
	if kind == "file" {
		return true
	}
	switch d.ext {
	case "jpg", "png", "gif", "webp":
		return kind == "image"
	case "mp3", "wav", "ogg", "flac", "m4a":
		return kind == "audio"
	case "mp4", "webm", "mov":
		return kind == "video"
	}
	return false
}

func hasPrefix(p []byte) func([]byte) bool {
	return func(b []byte) bool { return bytes.HasPrefix(b, p) }
}

// riffWith 匹配 RIFF 容器:4B "RIFF" + 4B 大小 + 4B 形式标识。
// webp 和 wav 同壳,形式标识区分它们。
func riffWith(form string) func([]byte) bool {
	return func(b []byte) bool {
		return bytes.HasPrefix(b, []byte("RIFF")) && len(b) >= 12 && string(b[8:12]) == form
	}
}

// isMP3:ID3 标签开头,或 MPEG 帧同步字(11 位全 1)。
// 帧同步单独出现会有误报(任何 0xFF Ex/Fx 都像),但它前面还有
// 版本/层位可交叉验证;对媒体服务来说,误报的代价只是「把一段
// 恰好像 MP3 的二进制认成 MP3」,接受。
func isMP3(b []byte) bool {
	if bytes.HasPrefix(b, []byte("ID3")) {
		return true
	}
	if len(b) < 2 {
		return false
	}
	return b[0] == 0xFF && b[1]&0xE0 == 0xE0
}

// hasFtyp 匹配 ISO BMFF 容器(mp4/mov/m4a 共用的盒结构):
// 4B 大小 + 4B "ftyp"。brand 在其后 4 字节,由 ftypBrand 精确匹配。
func hasFtyp(b []byte) bool {
	return len(b) >= 8 && string(b[4:8]) == "ftyp"
}

func ftypBrand(brand string) func([]byte) bool {
	return func(b []byte) bool {
		return len(b) >= 12 && string(b[4:8]) == "ftyp" && string(b[8:12]) == brand
	}
}
