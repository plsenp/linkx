package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func sign(secret, ts string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(body)
	return "sha256=" + hex.EncodeToString(mac.Sum(nil))
}

func headers(ts, sig string) http.Header {
	h := http.Header{}
	h.Set(HeaderTimestamp, ts)
	h.Set(HeaderSignature, sig)
	return h
}

func TestVerifyOK(t *testing.T) {
	secret := "s3"
	body := []byte(`{"event_id":"m1","type":"card.action","card_id":"c1","action_id":"approve","uid":42}`)
	ts := "1700000000123"
	v := NewVerifier(secret)
	now := time.UnixMilli(1700000000123)
	if err := v.Verify(headers(ts, sign(secret, ts, body)), body, now); err != nil {
		t.Fatalf("verify: %v", err)
	}
}

func TestVerifyRejects(t *testing.T) {
	secret := "s3"
	body := []byte(`{"x":1}`)
	ts := "1700000000123"
	sig := sign(secret, ts, body)
	now := time.UnixMilli(1700000000123)
	v := NewVerifier(secret)

	cases := []struct {
		name string
		h    http.Header
		b    []byte
		now  time.Time
	}{
		{"body tampered", headers(ts, sig), []byte(`{"x":2}`), now},
		{"wrong secret", headers(ts, sign("other", ts, body)), body, now},
		{"expired", headers(ts, sig), body, now.Add(DefaultTolerance + time.Second)},
		{"future", headers(ts, sig), body, now.Add(-DefaultTolerance - time.Second)},
		{"missing sig", headers(ts, ""), body, now},
		{"missing ts", http.Header{HeaderSignature: []string{sig}}, body, now},
		{"bad prefix", headers(ts, "md5=abc"), body, now},
		{"ts not number", headers("abc", sig), body, now},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := v.Verify(tc.h, tc.b, tc.now); err == nil {
				t.Fatal("want error, got nil")
			}
		})
	}

	// 没配密钥必须拒绝一切,而不是"空密钥算出空签名也算过"。
	empty := &Verifier{}
	if err := empty.Verify(headers(ts, sign("", ts, body)), body, now); err == nil {
		t.Fatal("empty secret must fail closed")
	}
}

func TestVerifyToleratesClockSkewWithinWindow(t *testing.T) {
	secret := "s3"
	body := []byte(`{}`)
	ts := "1700000000123"
	v := NewVerifier(secret)
	// 只要在 ±5 分钟内都应通过(时间戳参与签名,和 now 无关)。
	now, _ := strconv.ParseInt(ts, 10, 64)
	if err := v.Verify(headers(ts, sign(secret, ts, body)), body, time.UnixMilli(now+DefaultTolerance.Milliseconds()-1)); err != nil {
		t.Fatalf("within window should pass: %v", err)
	}
}

func TestParseCardAction(t *testing.T) {
	body := []byte(`{"event_id":"m1","type":"card.action","conv":"c1","seq":12,"card_id":"card-1","action_id":"approve","uid":42,"payload":{"note":"ok"},"ts":1700000000123}`)
	ev, err := ParseCardAction(body)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if ev.EventID != "m1" || ev.CardID != "card-1" || ev.ActionID != "approve" || ev.UID != 42 || ev.Seq != 12 {
		t.Fatalf("unexpected event: %+v", ev)
	}
	if _, err := ParseCardAction([]byte(`{"type":"card.action"}`)); err == nil {
		t.Fatal("missing fields must fail")
	}
}
