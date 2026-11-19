package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TLS 配置的失败模式很集中:要么启动就报错,要么在某个客户端的握手日志里
// 变成一行 "certificate signed by unknown authority"。这组测试守的是前者 ——
// 所有「配错了」的情况都必须在这里变成 error,而不是变成一个能起来的服务。

func TestTLSMinVersion(t *testing.T) {
	cases := []struct {
		in     string
		want   uint16
		wantOK bool
	}{
		{"", tls.VersionTLS12, true}, // 不填 = 1.2
		{"1.2", tls.VersionTLS12, true},
		{"1.3", tls.VersionTLS13, true},
		{"1.0", 0, false}, // 已弃用,不允许配
		{"1.1", 0, false},
		{"TLS1.2", 0, false}, // 只认数字,不猜写法
		{"2.0", 0, false},
	}
	for _, c := range cases {
		got, err := tlsMinVersion(c.in)
		if c.wantOK {
			if err != nil {
				t.Errorf("%q: 意外错误 %v", c.in, err)
			} else if got != c.want {
				t.Errorf("%q: = %x,期望 %x", c.in, got, c.want)
			}
			continue
		}
		if err == nil {
			t.Errorf("%q: 应当报错,实际返回 %x", c.in, got)
		}
	}
}

func TestLoadTLSDisabledWhenEmpty(t *testing.T) {
	var c config
	cfg, err := c.loadTLS()
	if err != nil {
		t.Fatalf("两个路径都空不该报错: %v", err)
	}
	if cfg != nil {
		t.Fatalf("两个路径都空时应当返回 nil,得到 %+v", cfg)
	}
}

func TestLoadTLSRejectsHalfConfigured(t *testing.T) {
	for _, tc := range []struct{ cert, key string }{
		{"cert.pem", ""},
		{"", "key.pem"},
	} {
		c := config{}
		c.TLS.CertFile, c.TLS.KeyFile = tc.cert, tc.key
		if _, err := c.loadTLS(); err == nil {
			t.Errorf("cert=%q key=%q 应当报错:半配置的 TLS 在运行时表现为握手失败",
				tc.cert, tc.key)
		}
	}
}

func TestLoadTLSRejectsMissingFiles(t *testing.T) {
	dir := t.TempDir()
	c := config{}
	c.TLS.CertFile = filepath.Join(dir, "nope.pem")
	c.TLS.KeyFile = filepath.Join(dir, "nope.key")
	if _, err := c.loadTLS(); err == nil {
		t.Fatal("证书文件不存在时应当报错")
	}
}

func TestLoadTLS(t *testing.T) {
	certPath, keyPath := writeTestCert(t)

	c := config{}
	c.TLS.CertFile = certPath
	c.TLS.KeyFile = keyPath
	c.TLS.MinVersion = "1.3"

	cfg, err := c.loadTLS()
	if err != nil {
		t.Fatalf("loadTLS: %v", err)
	}
	if cfg.MinVersion != tls.VersionTLS13 {
		t.Errorf("MinVersion = %x,期望 1.3", cfg.MinVersion)
	}
	if len(cfg.Certificates) != 1 {
		t.Errorf("证书数 = %d,期望 1", len(cfg.Certificates))
	}
	// WebSocket 的握手是 HTTP/1.1,显式声明以免浏览器在 ALPN 上猜。
	if len(cfg.NextProtos) != 1 || cfg.NextProtos[0] != "http/1.1" {
		t.Errorf("NextProtos = %v,期望 [http/1.1]", cfg.NextProtos)
	}
	if cfg.MinVersion < tls.VersionTLS12 {
		t.Error("最低版本不能低于 1.2")
	}
}

// writeTestCert 往临时目录写一对自签的 cert/key,返回路径。
func writeTestCert(t *testing.T) (certPath, keyPath string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成私钥: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "linkx-config-test"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("签发证书: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("编码私钥: %v", err)
	}

	dir := t.TempDir()
	certPath = filepath.Join(dir, "cert.pem")
	keyPath = filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{
		Type: "CERTIFICATE", Bytes: der,
	}), 0o600); err != nil {
		t.Fatalf("写证书: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{
		Type: "EC PRIVATE KEY", Bytes: keyDER,
	}), 0o600); err != nil {
		t.Fatalf("写私钥: %v", err)
	}
	return certPath, keyPath
}
