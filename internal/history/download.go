package history

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/plsenp/linkx/internal/archive"
)

// 冷数据下载端点。
//
// 它不在 gRPC 服务里,也不走长连接:导出对象是几 MB 的 gzip,长连接的帧
// 上限是 64KB,走它等于自己造一个分段协议。单独开一个 HTTP 端口做流式
// 传输,是这个场景里最省事的做法。
//
// 为什么是服务端代理而不是 presigned URL:
//
//  1. 对象存储通常是内网 SeaweedFS,移动端根本够不着;
//  2. endpoint 是部署细节,下发给客户端等于把拓扑写进协议;
//  3. 代理能在下载这一刻重新校验成员资格。presigned URL 签出去之后撤不回
//     —— 用户被踢出群,URL 还剩 50 分钟有效。
//
// 代价是服务端出带宽。冷读是低频操作,先接受。

// TaskStore 是下载端点需要的那一件事:按 (task_id, token) 换出一个任务。
//
// 抽成接口而不是直接拿 *archive.Tasks:本包的测试不需要一个真的 PG,
// 而且它只有这一个方法 —— 传整个 Tasks 等于让下载端点拥有建任务、改状态
// 的能力,那是不该有的权限。
type TaskStore interface {
	ValidateDownload(ctx context.Context, taskID, token string) (archive.Task, error)
}

// DownloadConfig 是下载端点的依赖。
type DownloadConfig struct {
	Tasks  TaskStore
	Blob   archive.BlobStore
	Access Access
	// Prefix 是挂载前缀,默认 /v1/cold。
	Prefix string
	Logger *slog.Logger
}

// Download 是冷数据下载的 http.Handler。
type Download struct {
	tasks  TaskStore
	blob   archive.BlobStore
	access Access
	prefix string
	log    *slog.Logger
}

// NewDownload 建一个下载 handler。
//
// 用 http.ServeMux 的方法+路径模板(Go 1.22+)而不是自己解析 URL:
// 把「只接受 GET」和「路径形状」交给标准库,少一处手写的分支就少一处
// 「忘了判方法」的机会。
func NewDownload(cfg DownloadConfig) (*Download, error) {
	if cfg.Tasks == nil || cfg.Blob == nil || cfg.Access == nil {
		return nil, errors.New("history: download 需要 Tasks / Blob / Access")
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "/v1/cold"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Download{
		tasks:  cfg.Tasks,
		blob:   cfg.Blob,
		access: cfg.Access,
		prefix: strings.TrimSuffix(cfg.Prefix, "/"),
		log:    cfg.Logger,
	}, nil
}

// Handler 返回挂好路由的 mux。
func (d *Download) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+d.prefix+"/export/{taskID}", d.serveExport)
	return mux
}

func (d *Download) serveExport(w http.ResponseWriter, r *http.Request) {
	taskID := r.PathValue("taskID")
	token := bearer(r.Header.Get("Authorization"))
	if taskID == "" || token == "" {
		// 不带 token 就不去查库:这个端点是公开可访问的,先挡掉没有凭证的
		// 请求,免得扫描器把 QPS 全花在数据库上。
		http.Error(w, "missing token", http.StatusUnauthorized)
		return
	}

	// 元数据阶段(查任务/权限)用短超时;下载本体用请求 ctx,不设总时限 ——
	// 慢移动网下 MB 级 gzip 会被 30s 截断,而 gzip 流没有 Range 续传,
	// 截断等于让用户重来。服务端不设 WriteTimeout(见 wire/entry.go 的说明),
	// 上限由客户端断开/前置代理控制。
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	task, err := d.tasks.ValidateDownload(ctx, taskID, token)
	if err != nil {
		// 令牌无效、过期、任务不存在、对象已被清理 —— 一律 404。
		// 区分它们只会告诉攻击者「这个 task_id 存在」。
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	// 成员校验放在这里,而不是信任「建任务时验过了」:建任务到下载之间
	// 可能隔了几分钟到几小时(token TTL 1 小时),中间用户可能已经退群。
	ok, err := d.access.CanAccess(r.Context(), task.ConvID, task.UID)
	if err != nil {
		d.log.Error("download access check failed", "task", taskID, "conv", task.ConvID, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	if !ok {
		d.log.Info("download denied: no longer a member", "task", taskID, "conv", task.ConvID, "uid", task.UID)
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}

	// 产物已被 GC 删掉(任务行还在,object_key 已清空)。410 而不是 404:
	// 客户端据此知道要重建任务,而不是「这个 task_id 从来不存在」。
	if task.ObjectKey == "" {
		http.Error(w, "export expired", http.StatusGone)
		return
	}

	rc, err := d.blob.Get(r.Context(), task.ObjectKey)
	if err != nil {
		if errors.Is(err, archive.ErrNotFound) {
			// 对象过了保留期被 GC 删了,而任务行还在。客户端应该重建任务。
			http.Error(w, "export expired", http.StatusGone)
			return
		}
		d.log.Error("download object failed", "task", taskID, "key", task.ObjectKey, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	defer func() { _ = rc.Close() }()

	w.Header().Set("Content-Type", "application/gzip")
	w.Header().Set("Content-Disposition", `attachment; filename="history.jsonl.gz"`)
	if task.Bytes > 0 {
		// 有精确大小时给 Content-Length:客户端能显示进度,也能在断流时
		// 立刻发现收少了。Set 而不是 Add,避免和 net/http 的自动推断打架。
		w.Header().Set("Content-Length", strconv.FormatInt(task.Bytes, 10))
	}
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, rc); err != nil {
		// 响应已经开始了,不能改状态码。记录一下:客户端断开是常态
		// (用户切后台),但如果是对象存储读失败,这里能看到。
		d.log.Warn("download interrupted", "task", taskID, "err", err)
	}
}

func bearer(h string) string {
	const p = "Bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}
