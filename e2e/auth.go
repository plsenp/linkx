package main

// 认证相关:e2e 的网关走独立认证服务(cmd/authmock),这些辅助负责操纵它。

import (
	"fmt"
	"io"
	"net/http"
	"strings"
)

// authAdmin 是 authmock 的管理端口。管理面是 mock 自己的事,不进 linkx 的
// proto 契约 —— 「怎么吊销一个 token」属于认证服务自己,这次拆分的全部意义
// 就是不让 linkx 知道这件事。
const authAdmin = "http://127.0.0.1:9101"

// revokeToken 吊销一个 token。之后网关回源会拿到 UNAUTHENTICATED。
func revokeToken(token string) {
	post(authAdmin+"/revoke", fmt.Sprintf(`{"token":%q}`, token))
}

// expireToken 把 token 的过期时间改成 now+N 秒。
//
// 用于「token 临期」场景:比 revoke 温和,token 本身还有效,只是快到期 ——
// 网关应该按 expires_at 缩短缓存而不是拒绝。
func expireToken(token string, in int64) {
	post(authAdmin+"/expire", fmt.Sprintf(`{"token":%q,"in":%d}`, token, in))
}

func post(url, body string) {
	resp, err := http.Post(url, "application/json", strings.NewReader(body))
	if err != nil {
		fatal("auth admin", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusNoContent {
		b, _ := io.ReadAll(resp.Body)
		fail("%s: status=%d body=%s", url, resp.StatusCode, b)
	}
}
