package main

// 媒体上传/下载的用例。独立 HTTP 服务(127.0.0.1:8200),与网关长连接
// 完全是两条路 —— 这里验的是「上传 → 发消息 → 推送 → 另一端下载」
// 这条用户可感知的完整链路,以及 HTTP 层自己的鉴权与限制。

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	convv1 "github.com/plsenp/linkx/proto/linkx/conv/v1"
	msgv1 "github.com/plsenp/linkx/proto/linkx/msg/v1"
)

const mediaBaseURL = "http://127.0.0.1:8200"

// pngOne 构造一张合法的 1x1 PNG。检测只看头部,正文用不了真图;
// 但头部必须是真 PNG,否则 415。
var pngOne = append([]byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A},
	bytes.Repeat([]byte{0}, 128)...)

// mediaPut / mediaGet 是对媒体服务最薄的两个封装:状态码与 body 原样
// 返回,断言留在用例里 —— helper 不做断言,否则失败时看不到原始响应。
func mediaPut(kind, token string, body []byte) (*http.Response, error) {
	req, err := http.NewRequest("PUT", mediaBaseURL+"/v1/media/"+kind, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Length", fmt.Sprint(len(body)))
	req.Header.Set("Authorization", "Bearer "+token)
	return http.DefaultClient.Do(req)
}

func mediaGet(url, token string) (*http.Response, error) {
	req, err := http.NewRequest("GET", mediaBaseURL+url, nil)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return http.DefaultClient.Do(req)
}

func runMedia() {
	fmt.Println("---- 媒体:上传 → 发消息 → 下载 ----")

	// bob 在主套件中段的「退群」用例里退了群(seq=3 的 MEMBER_LEFT 之后
	// 他就不再是 g:e2e 成员)。媒体链路需要第二端收推送,先把人加回来,
	// 顺便产生的 MEMBER_JOINED 事件不会影响后续断言。
	if _, err := convSvc.AddMember(context.Background(), &convv1.AddMemberRequest{
		ConvId: convID, ActorUid: uidAlice, Uid: uidBob,
	}); err != nil {
		fail("把 bob 加回群: %v", err)
		return
	}
	time.Sleep(300 * time.Millisecond) // 等加群事件流过,避免它混进后面的推送断言

	// 1. alice 上传 PNG。
	resp, err := mediaPut("image", tkAlice, pngOne)
	if err != nil {
		fail("上传请求失败: %v", err)
		return
	}
	var up struct {
		URL    string `json:"url"`
		Size   int64  `json:"size"`
		SHA256 string `json:"sha256"`
		MIME   string `json:"mime"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&up); err != nil {
		fail("解上传响应: %v", err)
		return
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fail("上传 status = %d, want 200", resp.StatusCode)
		return
	}
	if !strings.HasPrefix(up.URL, "/v1/media/"+fmt.Sprint(uidAlice)+"/") ||
		!strings.HasSuffix(up.URL, ".png") {
		fail("url 形状不对: %q", up.URL)
		return
	}
	sum := sha256.Sum256(pngOne)
	if up.SHA256 != hex.EncodeToString(sum[:]) || up.Size != int64(len(pngOne)) ||
		up.MIME != "image/png" {
		fail("上传元数据不对: size=%d mime=%s", up.Size, up.MIME)
		return
	}
	ok("上传 PNG → %s (%d B, %s)", up.URL, up.Size, up.MIME)

	// 2. 先把 bob 连好再发消息。推送只给「当时在线」的连接:先发后连,
	// bob 会错过推送 —— 那是语义,不是 bug(离线补偿走 History 补拉,
	// 那是 SDK 层的事)。这条用例验的是在线推送,顺序必须是「接收方
	// 就位 → 发送」。
	bob, err := dial(gatewayAddr)
	if err != nil {
		fail("connect bob: %v", err)
		return
	}
	defer bob.Close()
	bob.auth(tkBob, "web")

	// 3. alice 发 Image 消息,url 用上传返回的相对路径。
	alice, err := dial(gatewayAddr)
	if err != nil {
		fail("connect alice: %v", err)
		return
	}
	defer alice.Close()
	alice.auth(tkAlice, "web")
	alice.sendMsgRaw(convID, "media-"+fmt.Sprint(time.Now().UnixMilli()),
		&msgv1.Content{Body: &msgv1.Content_Image{Image: &msgv1.Image{
			Url: up.URL, Size: int64(len(pngOne)),
		}}})

	// 4. bob 收到推送,url 一致。
	p := bob.expectPushKind(convID, "", 5*time.Second)
	if p == nil {
		return
	}
	var c msgv1.Content
	if err := proto.Unmarshal(p.GetBody(), &c); err != nil {
		fail("解推送 Content: %v", err)
		return
	}
	img := c.GetImage()
	if img == nil || img.GetUrl() != up.URL {
		fail("推送里的图片 url = %q, want %q", img.GetUrl(), up.URL)
		return
	}
	ok("bob 收到 Image 推送,url 与上传一致")

	// 4. bob 下载,内容一致。
	dl, err := mediaGet(up.URL, tkBob)
	if err != nil {
		fail("下载请求失败: %v", err)
		return
	}
	got, _ := io.ReadAll(dl.Body)
	dl.Body.Close()
	if dl.StatusCode != http.StatusOK {
		fail("下载 status = %d, want 200", dl.StatusCode)
		return
	}
	if !bytes.Equal(got, pngOne) {
		fail("下载内容不一致: got %d B, want %d B", len(got), len(pngOne))
		return
	}
	if ct := dl.Header.Get("Content-Type"); ct != "image/png" {
		fail("下载 Content-Type = %q, want image/png", ct)
		return
	}
	ok("bob 下载成功,字节与 Content-Type 一致")

	// 5. carol(与这个会话毫无关系)也能下载 —— 这是**显式契约**,
	// 不是漏掉成员校验:媒体上传时还没有归属,转发后同一 url 出现在
	// 多个会话,按 conv 校验在这个模型下不成立。可见性靠 url 不可猜
	// (32 位 hex) + token 有效。这条用例固定契约,防止将来有人
	// 「顺手加上成员校验」把转发弄坏。
	dl, err = mediaGet(up.URL, tkCarol)
	if err != nil {
		fail("carol 下载请求失败: %v", err)
		return
	}
	dl.Body.Close()
	if dl.StatusCode != http.StatusOK {
		fail("carol(非会话成员)下载 status = %d, want 200(显式契约)", dl.StatusCode)
		return
	}
	ok("carol(非成员)凭有效 token 下载成功 —— 下载不校验会话成员")

	// 6. 无 token / 假 token → 401。
	dl, _ = mediaGet(up.URL, "")
	if dl != nil {
		dl.Body.Close()
	}
	if dl == nil || dl.StatusCode != http.StatusUnauthorized {
		fail("无 token 下载 status = %v, want 401", statusOf(dl))
		return
	}
	dl, _ = mediaGet(up.URL, "tk-fake")
	if dl != nil {
		dl.Body.Close()
	}
	if dl == nil || dl.StatusCode != http.StatusUnauthorized {
		fail("假 token 下载 status = %v, want 401", statusOf(dl))
		return
	}
	ok("无 token / 假 token 均 401")

	// 7. 伪装:纯文本报成 image → 415。判型只认字节,不认自报。
	resp, err = mediaPut("image", tkAlice, []byte("plain text pretending to be a picture"))
	if err != nil {
		fail("伪装上传请求失败: %v", err)
		return
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		fail("伪装上传 status = %d, want 415", resp.StatusCode)
		return
	}
	ok("文本伪装图片被拒(415)")

	// 8. 超限(media.json max_bytes = 1MB)→ 413。
	big := make([]byte, 1200*1024)
	copy(big, pngOne)
	resp, err = mediaPut("image", tkAlice, big)
	if err != nil {
		fail("超限上传请求失败: %v", err)
		return
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		fail("超限上传 status = %d, want 413", resp.StatusCode)
		return
	}
	ok("超过 1MB 被拒(413)")

	// 9. 不存在的 key → 404,与形状不对同码(不提供枚举 oracle)。
	dl, _ = mediaGet("/v1/media/"+fmt.Sprint(uidAlice)+"/0123456789abcdef0123456789abcdef.png", tkAlice)
	if dl != nil {
		dl.Body.Close()
	}
	if dl == nil || dl.StatusCode != http.StatusNotFound {
		fail("不存在的 key status = %v, want 404", statusOf(dl))
		return
	}
	ok("不存在的 key → 404")
}

func statusOf(r *http.Response) any {
	if r == nil {
		return "nil"
	}
	return r.StatusCode
}
