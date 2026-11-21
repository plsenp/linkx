package history

// 冷数据下载端点的测试。重点不是「能下载」,而是三条拒绝路径:
// 令牌不对、成员资格已失效、对象已过期。前两条少一条都是越权。

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/plsenp/linkx/internal/archive"
)

type fakeTaskStore struct {
	task archive.Task
	err  error
}

func (f *fakeTaskStore) ValidateDownload(context.Context, string, string) (archive.Task, error) {
	if f.err != nil {
		return archive.Task{}, f.err
	}
	return f.task, nil
}

type fakeBlob struct {
	body  string
	err   error
	calls int
}

func (f *fakeBlob) Put(context.Context, string, io.Reader, int64) error { return nil }
func (f *fakeBlob) Get(context.Context, string) (io.ReadCloser, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return io.NopCloser(strings.NewReader(f.body)), nil
}
func (f *fakeBlob) Stat(context.Context, string) (int64, error) { return int64(len(f.body)), nil }
func (f *fakeBlob) Delete(context.Context, string) error        { return nil }

func newDownload(t *testing.T, tasks TaskStore, blob archive.BlobStore, allow bool) http.Handler {
	t.Helper()
	d, err := NewDownload(DownloadConfig{
		Tasks:  tasks,
		Blob:   blob,
		Access: &fakeAccess{allow: allow},
		Logger: testLogger(),
	})
	if err != nil {
		t.Fatalf("new download: %v", err)
	}
	return d.Handler()
}

func get(h http.Handler, path, token string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestDownloadOK(t *testing.T) {
	tasks := &fakeTaskStore{task: archive.Task{
		ID: "t1", ConvID: "g:1", UID: 7, Status: archive.StatusReady,
		ObjectKey: "export/x.jsonl.gz", Bytes: 5,
	}}
	blob := &fakeBlob{body: "hello"}
	h := newDownload(t, tasks, blob, true)

	rec := get(h, "/v1/cold/export/t1", "tok")
	if rec.Code != http.StatusOK {
		t.Fatalf("code = %d, body = %s", rec.Code, rec.Body.String())
	}
	if rec.Body.String() != "hello" {
		t.Fatalf("body = %q", rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/gzip" {
		t.Fatalf("content-type = %q", ct)
	}
	if cl := rec.Header().Get("Content-Length"); cl != "5" {
		t.Fatalf("content-length = %q", cl)
	}
}

// 没有令牌的请求不该打到数据库 —— 这个端点是公网可达的,扫描器会把它
// 当靶子。
func TestDownloadWithoutTokenSkipsStore(t *testing.T) {
	tasks := &fakeTaskStore{err: errors.New("should not be called")}
	blob := &fakeBlob{body: "x"}
	h := newDownload(t, tasks, blob, true)

	rec := get(h, "/v1/cold/export/t1", "")
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("code = %d", rec.Code)
	}
	if blob.calls != 0 {
		t.Fatal("没有令牌却去取对象了")
	}
}

// 令牌无效 / 过期 / 任务不存在,一律 404:区分它们等于确认 task_id 存在。
func TestDownloadInvalidTokenIs404(t *testing.T) {
	tasks := &fakeTaskStore{err: archive.ErrTaskNotFound}
	h := newDownload(t, tasks, &fakeBlob{body: "x"}, true)

	rec := get(h, "/v1/cold/export/t1", "bad")
	if rec.Code != http.StatusNotFound {
		t.Fatalf("code = %d", rec.Code)
	}
}

// 建任务时在群、下载时已退群 —— 这是代理下载相对 presigned URL 的唯一
// 实质性优势,必须有用例守住。
func TestDownloadDeniedAfterLeaving(t *testing.T) {
	tasks := &fakeTaskStore{task: archive.Task{
		ID: "t1", ConvID: "g:1", UID: 7, Status: archive.StatusReady, ObjectKey: "k",
	}}
	blob := &fakeBlob{body: "secret"}
	h := newDownload(t, tasks, blob, false)

	rec := get(h, "/v1/cold/export/t1", "tok")
	if rec.Code != http.StatusForbidden {
		t.Fatalf("code = %d", rec.Code)
	}
	if blob.calls != 0 {
		t.Fatal("权限拒绝却读了对象")
	}
}

// 导出对象 24 小时被清理,而任务行还在。返回 410 让客户端知道要重建任务,
// 而不是重试同一个下载。
func TestDownloadObjectGone(t *testing.T) {
	tasks := &fakeTaskStore{task: archive.Task{
		ID: "t1", ConvID: "g:1", UID: 7, Status: archive.StatusReady, ObjectKey: "k",
	}}
	h := newDownload(t, tasks, &fakeBlob{err: archive.ErrNotFound}, true)

	rec := get(h, "/v1/cold/export/t1", "tok")
	if rec.Code != http.StatusGone {
		t.Fatalf("code = %d", rec.Code)
	}
}

// 只接受 GET。POST 走到 mux 的 405,而不是进到 handler 里。
func TestDownloadRejectsPost(t *testing.T) {
	h := newDownload(t, &fakeTaskStore{}, &fakeBlob{}, true)
	req := httptest.NewRequest(http.MethodPost, "/v1/cold/export/t1", nil)
	req.Header.Set("Authorization", "Bearer tok")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("code = %d", rec.Code)
	}
}
