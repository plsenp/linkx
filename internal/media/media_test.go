package media

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// memBlob 是测试用的内存对象存储。putErr/getErr/slow 用来注入故障
// 与延迟 —— 单测要能模拟「存储挂了」和「存储很慢」,而不只是 happy path。
type memBlob struct {
	mu     sync.Mutex
	objs   map[string][]byte
	putErr  error
	getErr  error
	statErr error
	slow    time.Duration
}

func newMemBlob() *memBlob { return &memBlob{objs: make(map[string][]byte)} }

func (m *memBlob) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	if m.slow > 0 {
		select {
		case <-time.After(m.slow):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if m.putErr != nil {
		return m.putErr
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if int64(len(b)) != size {
		return fmt.Errorf("size mismatch: got %d, want %d", len(b), size)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objs[key] = b
	return nil
}

// GetRange 与真实 S3 实现同语义:一次返回区间与总大小。
func (m *memBlob) GetRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, int64, error) {
	if m.getErr != nil {
		return nil, 0, m.getErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[key]
	if !ok {
		return nil, 0, ErrNotFound
	}
	size := int64(len(b))
	if start < 0 || start >= size {
		return nil, size, ErrRangeNotSatisfiable
	}
	end := size
	if length > 0 && start+length < end {
		end = start + length
	}
	return io.NopCloser(bytes.NewReader(b[start:end])), size, nil
}

func (m *memBlob) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if m.getErr != nil {
		return nil, m.getErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[key]
	if !ok {
		return nil, ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (m *memBlob) Stat(ctx context.Context, key string) (int64, error) {
	if m.statErr != nil {
		return 0, m.statErr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[key]
	if !ok {
		return 0, ErrNotFound
	}
	return int64(len(b)), nil
}

func okAuth(uid int64) AuthenticatorFunc {
	return func(context.Context, string) (int64, error) { return uid, nil }
}

func badAuth() AuthenticatorFunc {
	return func(context.Context, string) (int64, error) { return 0, errors.New("invalid") }
}

// pngBytes 构造一个最小 PNG 头 + 垃圾正文。检测只看前若干字节,
// 正文是什么不重要。
func pngBytes(n int) []byte {
	b := make([]byte, n)
	copy(b, []byte{0x89, 'P', 'N', 'G', 0x0D, 0x0A, 0x1A, 0x0A})
	for i := 8; i < n; i++ {
		b[i] = byte(i)
	}
	return b
}

func put(t *testing.T, h http.Handler, kind, token string, body []byte) *http.Response {
	t.Helper()
	req := httptest.NewRequest("PUT", "/v1/media/"+kind, bytes.NewReader(body))
	req.Header.Set("Content-Length", fmt.Sprint(len(body)))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Result()
}

func get(t *testing.T, h http.Handler, path, token string) *http.Response {
	t.Helper()
	req := httptest.NewRequest("GET", path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Result()
}

func TestPutImageSuccess(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1001), Blob: newMemBlob()})
	body := pngBytes(4096)
	resp := put(t, h.Handler(), "image", "tk", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var res uploadResult
	if err := jsonDecode(resp.Body, &res); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !strings.HasPrefix(res.URL, "/v1/media/1001/") || !strings.HasSuffix(res.URL, ".png") {
		t.Fatalf("url = %q, want /v1/media/1001/<hex>.png", res.URL)
	}
	if res.Size != int64(len(body)) {
		t.Fatalf("size = %d, want %d", res.Size, len(body))
	}
	if res.MIME != "image/png" {
		t.Fatalf("mime = %q", res.MIME)
	}
	sum := sha256.Sum256(body)
	if res.SHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("sha256 mismatch")
	}
}

func TestPutDisguisedTypeRejected(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1), Blob: newMemBlob()})
	// 纯文本冒充图片:自报 kind=image,内容判不出任何图像魔数 → 415。
	resp := put(t, h.Handler(), "image", "tk", []byte("this is definitely not a png"))
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("status = %d, want 415", resp.StatusCode)
	}
}

func TestPutFileAllowsUnknown(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1), Blob: newMemBlob()})
	resp := put(t, h.Handler(), "file", "tk", []byte("# markdown notes\nsome text"))
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	var res uploadResult
	_ = jsonDecode(resp.Body, &res)
	if !strings.HasSuffix(res.URL, ".bin") || res.MIME != "application/octet-stream" {
		t.Fatalf("file 类未识别内容应放行为 bin: url=%q mime=%q", res.URL, res.MIME)
	}
}

func TestPutAudioBrandMismatch(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1), Blob: newMemBlob()})
	// ftyp 容器但 brand 是 "isom"(mp4):报成 audio 应被拒。
	b := make([]byte, 64)
	copy(b[4:], "ftypisom")
	resp := put(t, h.Handler(), "audio", "tk", b)
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("status = %d, want 415", resp.StatusCode)
	}
	// 同样内容报成 video → 放行。
	resp = put(t, h.Handler(), "video", "tk", b)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
}

func TestPutTooLarge(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1), Blob: newMemBlob(), MaxBytes: 1024})
	resp := put(t, h.Handler(), "image", "tk", pngBytes(4096))
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 413", resp.StatusCode)
	}
}

func TestPutEmptyAndNoLength(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1), Blob: newMemBlob()})
	resp := put(t, h.Handler(), "image", "tk", nil)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty body: status = %d, want 400", resp.StatusCode)
	}
	// chunked(Content-Length = -1):httptest.NewRequest 显式设。
	req := httptest.NewRequest("PUT", "/v1/media/image", bytes.NewReader(pngBytes(64)))
	req.ContentLength = -1
	req.Header.Set("Authorization", "Bearer tk")
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusLengthRequired {
		t.Fatalf("chunked: status = %d, want 411", rec.Code)
	}
}

func TestAuthRequired(t *testing.T) {
	h, _ := New(Config{Auth: badAuth(), Blob: newMemBlob()})
	hh := h.Handler()
	if r := put(t, hh, "image", "", pngBytes(64)); r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("no token: %d, want 401", r.StatusCode)
	}
	if r := put(t, hh, "image", "wrong", pngBytes(64)); r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("bad token: %d, want 401", r.StatusCode)
	}
	if r := get(t, hh, "/v1/media/1/x.png", ""); r.StatusCode != http.StatusUnauthorized {
		t.Fatalf("get no token: %d, want 401", r.StatusCode)
	}
}

func TestGetRoundTrip(t *testing.T) {
	blob := newMemBlob()
	h, _ := New(Config{Auth: okAuth(1), Blob: blob})
	body := pngBytes(2048)
	resp := put(t, h.Handler(), "image", "tk", body)
	var res uploadResult
	_ = jsonDecode(resp.Body, &res)

	// 另一个 uid 下载:下载只要求有效 token,不要求是上传者 ——
	// 这是刻意契约(转发场景),测试固定它。
	h2, _ := New(Config{Auth: okAuth(2002), Blob: blob})
	dl := get(t, h2.Handler(), res.URL, "tk2")
	if dl.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", dl.StatusCode)
	}
	if got := dl.Header.Get("Content-Type"); got != "image/png" {
		t.Fatalf("content-type = %q", got)
	}
	got, _ := io.ReadAll(dl.Body)
	if !bytes.Equal(got, body) {
		t.Fatalf("content mismatch: got %d bytes, want %d", len(got), len(body))
	}
}

func TestGetNotFoundAndBadKey(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1), Blob: newMemBlob()})
	hh := h.Handler()
	for _, path := range []string{
		"/v1/media/1001/0123456789abcdef0123456789abcdef.png", // 形状对,对象不存在
		"/v1/media/not-a-key",            // 形状不对
		"/v1/media/../../etc/passwd.png", // 穿越
		"/v1/media/1001/short.png",       // uuid 段太短
	} {
		if r := get(t, hh, path, "tk"); r.StatusCode != http.StatusNotFound {
			t.Fatalf("%q: status = %d, want 404", path, r.StatusCode)
		}
	}
}

func TestInflightLimit(t *testing.T) {
	blob := newMemBlob()
	blob.slow = 100 * time.Millisecond
	h, _ := New(Config{Auth: okAuth(1), Blob: blob, MaxInflightPerUID: 2, Timeout: 2 * time.Second})
	hh := h.Handler()

	var wg sync.WaitGroup
	statuses := make([]int, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req := httptest.NewRequest("PUT", "/v1/media/image", bytes.NewReader(pngBytes(64)))
			req.Header.Set("Content-Length", "64")
			req.Header.Set("Authorization", "Bearer tk")
			rec := httptest.NewRecorder()
			hh.ServeHTTP(rec, req)
			statuses[i] = rec.Code
		}(i)
	}
	wg.Wait()

	ok, limited := 0, 0
	for _, s := range statuses {
		switch s {
		case http.StatusOK:
			ok++
		case http.StatusTooManyRequests:
			limited++
		default:
			t.Fatalf("unexpected status %d", s)
		}
	}
	if ok != 2 || limited != 2 {
		t.Fatalf("ok=%d limited=%d, want 2/2", ok, limited)
	}
}

func TestKindUnknown(t *testing.T) {
	h, _ := New(Config{Auth: okAuth(1), Blob: newMemBlob()})
	if r := put(t, h.Handler(), "sticker", "tk", pngBytes(64)); r.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", r.StatusCode)
	}
}

// jsonDecode 独立一个小函数,让用例里少一行 import。
func jsonDecode(r io.Reader, v any) error {
	return json.NewDecoder(r).Decode(v)
}

func TestSniffTable(t *testing.T) {
	cases := []struct {
		name string
		head []byte
		ext  string
	}{
		{"jpeg", []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10}, "jpg"},
		{"gif89a", []byte("GIF89a...."), "gif"},
		{"webp", append([]byte("RIFF\x00\x00\x00\x00"), []byte("WEBPVP8 ")...), "webp"},
		{"wav", append([]byte("RIFF\x24\x00\x00\x00"), []byte("WAVEfmt ")...), "wav"},
		{"mp3-id3", append([]byte("ID3\x03\x00"), make([]byte, 32)...), "mp3"},
		{"mp3-sync", []byte{0xFF, 0xFB, 0x90, 0x00}, "mp3"},
		{"m4a", []byte("\x00\x00\x00\x20ftypM4A \x00\x00\x00\x00"), "m4a"},
		{"mov", []byte("\x00\x00\x00\x20ftypqt  \x00\x00\x00\x00"), "mov"},
		{"webm", []byte{0x1A, 0x45, 0xDF, 0xA3, 0x01}, "webm"},
		{"flac", []byte("fLaC\x00\x00\x00\x22"), "flac"},
		{"ogg", []byte("OggS\x00\x02"), "ogg"},
		{"pdf", []byte("%PDF-1.7"), "pdf"},
		{"zip", []byte{'P', 'K', 0x03, 0x04, 0x14}, "zip"},
		{"gzip", []byte{0x1F, 0x8B, 0x08, 0x00}, "gz"},
		{"unknown", []byte("hello world"), "bin"},
		{"empty", nil, "bin"},
	}
	for _, c := range cases {
		if got := sniff(c.head).ext; got != c.ext {
			t.Errorf("%s: ext = %q, want %q", c.name, got, c.ext)
		}
	}
}

// TestGetRange 验证 MD-01 的 Range 透传:206 + Content-Range + 字节区间内容。
// 原实现忽略 Range,视频拖动/断点续传每次都退化成全量下载。
func TestGetRange(t *testing.T) {
	blob := newMemBlob()
	h, _ := New(Config{Auth: okAuth(1), Blob: blob})
	body := pngBytes(2048)
	resp := put(t, h.Handler(), "image", "tk", body)
	var res uploadResult
	_ = jsonDecode(resp.Body, &res)

	req := httptest.NewRequest("GET", res.URL, nil)
	req.Header.Set("Authorization", "Bearer tk")
	req.Header.Set("Range", "bytes=100-199")
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusPartialContent {
		t.Fatalf("status = %d, want 206", rec.Code)
	}
	if got := rec.Header().Get("Content-Range"); got != "bytes 100-199/2048" {
		t.Fatalf("content-range = %q", got)
	}
	if got := rec.Header().Get("Content-Length"); got != "100" {
		t.Fatalf("content-length = %q, want 100", got)
	}
	if got := rec.Header().Get("Accept-Ranges"); got != "bytes" {
		t.Fatalf("accept-ranges = %q", got)
	}
	if got := rec.Body.Bytes(); !bytes.Equal(got, body[100:200]) {
		t.Fatalf("range body mismatch: got %d bytes", len(got))
	}
}

// TestGetRangeNotSatisfiable 验证越界 Range 回 416 且带 Content-Range: bytes */size。
func TestGetRangeNotSatisfiable(t *testing.T) {
	blob := newMemBlob()
	h, _ := New(Config{Auth: okAuth(1), Blob: blob})
	body := pngBytes(128)
	resp := put(t, h.Handler(), "image", "tk", body)
	var res uploadResult
	_ = jsonDecode(resp.Body, &res)

	req := httptest.NewRequest("GET", res.URL, nil)
	req.Header.Set("Authorization", "Bearer tk")
	req.Header.Set("Range", "bytes=999-1000")
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("status = %d, want 416", rec.Code)
	}
	if got := rec.Header().Get("Content-Range"); got != "bytes */128" {
		t.Fatalf("content-range = %q", got)
	}
}

// TestGetStorageFailureIs5xx 验证存储故障不再伪装成 404:
// 客户端看到 404 会以为文件被删了,而真正该做的是重试/告警。
func TestGetStorageFailureIs5xx(t *testing.T) {
	blob := newMemBlob()
	h, _ := New(Config{Auth: okAuth(1), Blob: blob})
	body := pngBytes(64)
	resp := put(t, h.Handler(), "image", "tk", body)
	var res uploadResult
	_ = jsonDecode(resp.Body, &res)

	blob.statErr = errors.New("s3 is down")
	req := httptest.NewRequest("GET", res.URL, nil)
	req.Header.Set("Authorization", "Bearer tk")
	rec := httptest.NewRecorder()
	h.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}
}
