// Package webhook 是 linkx → OA(或任意业务方)的 HTTP 回调验签辅助。
//
// 方向:linkx 的 ingress 在卡片动作等场景 POST 到业务方配置的 webhook_url。
// 业务方(OA)必须:
//
//  1. 校验 HMAC 签名与时间戳(防伪造 + 防重放);
//  2. 按 event_id(即 cmid)做幂等 —— 重投是常态,业务动作必须幂等。
//
// 签名格式(与 docs/oa-integration.md 的契约一致):
//
//	X-Linkx-Signature: sha256=hex(HMAC-SHA256(secret, "<ts>.<body>"))
//	X-Linkx-Timestamp: unix_ms
//
// 注意 `<ts>` 用请求头里的原始字符串参与签名,不要先解析再格式化;
// 否则前导零/精度差异会让签名对不上。
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

const (
	HeaderSignature = "X-Linkx-Signature"
	HeaderTimestamp = "X-Linkx-Timestamp"

	// DefaultTolerance 是防重放窗口(docs/oa-integration.md §3.3 约定 5 分钟)。
	DefaultTolerance = 5 * time.Minute
)

// Verifier 校验回调签名。Secret 与 linkx 侧配置的 webhook 密钥一致。
type Verifier struct {
	Secret    []byte
	Tolerance time.Duration
}

// NewVerifier 构造默认 5 分钟窗口的校验器。
func NewVerifier(secret string) *Verifier {
	return &Verifier{Secret: []byte(secret), Tolerance: DefaultTolerance}
}

// Verify 校验签名与时间戳。now 用于测试注入;生产传 time.Now()。
func (v *Verifier) Verify(h http.Header, body []byte, now time.Time) error {
	if len(v.Secret) == 0 {
		// fail-closed:没配密钥等于谁都能伪造回调。
		return errors.New("linkx/webhook: Secret 为空,拒绝所有回调")
	}
	tolerance := v.Tolerance
	if tolerance <= 0 {
		tolerance = DefaultTolerance
	}
	tsRaw := strings.TrimSpace(h.Get(HeaderTimestamp))
	if tsRaw == "" {
		return fmt.Errorf("linkx/webhook: 缺少 %s", HeaderTimestamp)
	}
	tsMillis, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return fmt.Errorf("linkx/webhook: %s 不是 unix 毫秒: %q", HeaderTimestamp, tsRaw)
	}
	skew := now.UnixMilli() - tsMillis
	if skew > tolerance.Milliseconds() || skew < -tolerance.Milliseconds() {
		return fmt.Errorf("linkx/webhook: 时间戳超出重放窗口(偏差 %dms,窗口 %s)", skew, tolerance)
	}
	sig := strings.TrimSpace(h.Get(HeaderSignature))
	const prefix = "sha256="
	if !strings.HasPrefix(sig, prefix) {
		return fmt.Errorf("linkx/webhook: %s 必须以 %q 开头", HeaderSignature, prefix)
	}
	want, err := hex.DecodeString(strings.TrimPrefix(sig, prefix))
	if err != nil {
		return fmt.Errorf("linkx/webhook: 签名不是合法 hex: %w", err)
	}

	mac := hmac.New(sha256.New, v.Secret)
	mac.Write([]byte(tsRaw))
	mac.Write([]byte("."))
	mac.Write(body)
	if !hmac.Equal(mac.Sum(nil), want) {
		return errors.New("linkx/webhook: 签名不匹配")
	}
	return nil
}

// CardActionEvent 是卡片动作回调的 body(见 docs/oa-integration.md §3.1)。
//
// Payload 全部由客户端提交,**不得信任**;审批结论/任职/权限必须由 OA 侧查库。
type CardActionEvent struct {
	EventID  string          `json:"event_id"` // = cmid,OA 用它做幂等
	Type     string          `json:"type"`     // "card.action"
	Conv     string          `json:"conv"`
	Seq      int64           `json:"seq"`
	CardID   string          `json:"card_id"`
	ActionID string          `json:"action_id"`
	UID      int64           `json:"uid"`
	Payload  json.RawMessage `json:"payload"`
	TS       int64           `json:"ts"`
}

// ParseCardAction 解析并做最小校验(不校验业务权限)。
func ParseCardAction(body []byte) (*CardActionEvent, error) {
	var ev CardActionEvent
	if err := json.Unmarshal(body, &ev); err != nil {
		return nil, fmt.Errorf("linkx/webhook: 解析 card.action: %w", err)
	}
	if ev.EventID == "" || ev.Type != "card.action" || ev.CardID == "" || ev.ActionID == "" || ev.UID == 0 {
		return nil, errors.New("linkx/webhook: card.action 缺少必要字段")
	}
	return &ev, nil
}
