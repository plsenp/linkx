// Package media 实现媒体的上传与下载 HTTP 面。
//
// 它补的是 SDK 设计文档里的服务端缺口 #4:Content 里 Image/File/Audio/Video
// 的 url 字段需要一个「上传服务」来签发(content.proto 的注释一直这么写,
// 只是服务一直不存在)。现在有了,并且是独立进程:
//
//	PUT  /v1/media/{kind}   kind ∈ image|file|audio|video
//	GET  /v1/media/{key}    key 形如 <uid>/<32位hex>.<ext>
//
// 为什么是独立 HTTP 进程,而不是网关长连接上的新命令:
//
//  1. 帧上限 64KB(LengthField codec),一个几 MB 的图片走长连接等于自己
//     造一个分段协议 —— 和冷读导出下载走独立端口是同一个理由;
//  2. 媒体的带宽特征(大流量、流式、可独立扩容)与消息进程完全不同,
//     挂在 core 上会让「发消息慢」和「传图片慢」互相背锅;
//  3. 与冷读下载一致:服务端代理,不下发 presigned URL。对象存储在内网,
//     客户端够不着,而 presign 签出去就撤不回。
//
// 鉴权模型(与冷读下载的关键差异,见 download 文档):
//
//	上传  Bearer <客户端 token> → 认证服务换 uid,key 里带 uid;
//	下载  Bearer <任意有效 token> → 放行,不校验会话成员。
//
// 下载不做成员校验不是偷懒:媒体在上传时还没有归属(消息没发出去),
// 转发后同一个 url 会出现在多个会话里,「按 conv 校验」在这个模型下
// 根本不成立。可见性靠两条:token 必须有效,以及 url 不可猜测
// (32 位 hex 随机)。谁拿到了 url,谁就是从某条消息里拿到的。
package media

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Authenticator 把客户端 token 换成 uid。
//
// 签名与 gateway.Authenticator 的 Authenticate(ctx, token) 对齐 —— 但 media
// 的 HTTP 请求里没有 device 概念,所以接口只收 media 实际拥有的信息。
// authclient.Client 的方法带 device 参数,不直接满足这个接口,由 cmd 侧
// 一行适配(见 cmd/media/main.go);测试用 AuthenticatorFunc。
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (int64, error)
}

// AuthenticatorFunc 让函数直接满足接口。
type AuthenticatorFunc func(ctx context.Context, token string) (int64, error)

func (f AuthenticatorFunc) Authenticate(ctx context.Context, token string) (int64, error) {
	return f(ctx, token)
}

// BlobStore 是对象存储的窄接口,与 archive.BlobStore 同形。
//
// 不直接 import archive.BlobStore 是刻意的:两个包的生命周期不同(归档是
// 后台批处理,媒体是客户端热路径),将来媒体要加 Range 读取、匿名读等
// 能力时不想被归档的接口形状拖住。用 archive.NewS3 建出来的实例天然满足
// 它,结构类型自动适配。
type BlobStore interface {
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	// GetRange 读对象的一段并返回总大小;length<=0 表示读到末尾。
	// 一次调用替代「Stat + Get(内部再 Stat)」的两次往返。
	GetRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, int64, error)
	Stat(ctx context.Context, key string) (int64, error)
}

// ErrNotFound 表示对象不存在。上层据此区分「没这个对象」和「存储挂了」
// —— 前者是数据状态,后者要重试。与 archive.ErrNotFound 同语义但不同一
// 个值:两个包的存储本来就该互不绑定。
var ErrNotFound = errors.New("media: object not found")

// ErrRangeNotSatisfiable 表示请求的字节区间超出对象大小(HTTP 416)。
var ErrRangeNotSatisfiable = errors.New("media: range not satisfiable")

// Config 是 handler 的依赖。
type Config struct {
	Auth Authenticator
	Blob BlobStore

	// MaxBytes 是单个上传的大小上限,默认 20MB。超出返回 413。
	// 用 http.MaxBytesReader 截断:它会在超限时把 body 读成一个错误,
	// 上传中途就能失败,而不是收完了再拒绝。
	MaxBytes int64

	// Timeout 是单个请求(含传输)的时限,默认 60s。20MB 在弱网(比如
	// 500KB/s)下要 40s,60s 留了余量;再大就该调配置而不是改代码。
	Timeout time.Duration

	// MaxInflightPerUID 是单个用户同时进行的请求数上限,默认 4。
	// 上传/下载都计入。没有它,一个用户可以开几百条连接把媒体服务的
	// 带宽占满 —— per-uid 是把「一个用户的滥用」限成一档,而不是挡掉。
	MaxInflightPerUID int

	// Prefix 是挂载前缀,默认 /v1/media。
	Prefix string

	Logger *slog.Logger
}

// Handler 是媒体上传/下载的 http.Handler。
type Handler struct {
	auth     Authenticator
	blob     BlobStore
	maxBytes int64
	timeout  time.Duration
	inflight int
	prefix   string
	log      *slog.Logger

	mu      sync.Mutex
	liveUID map[int64]int
}

// New 校验依赖并返回 handler。
func New(cfg Config) (*Handler, error) {
	if cfg.Auth == nil {
		return nil, errors.New("media: Auth is required")
	}
	if cfg.Blob == nil {
		return nil, errors.New("media: Blob is required")
	}
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 20 << 20
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 60 * time.Second
	}
	if cfg.MaxInflightPerUID <= 0 {
		cfg.MaxInflightPerUID = 4
	}
	if cfg.Prefix == "" {
		cfg.Prefix = "/v1/media"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Handler{
		auth:     cfg.Auth,
		blob:     cfg.Blob,
		maxBytes: cfg.MaxBytes,
		timeout:  cfg.Timeout,
		inflight: cfg.MaxInflightPerUID,
		prefix:   strings.TrimSuffix(cfg.Prefix, "/"),
		log:      cfg.Logger,
		liveUID:  make(map[int64]int),
	}, nil
}

// Handler 返回挂好路由的 mux。
//
// 路由用 Go 1.22 的方法+模板:{kind} 只匹配一段,{key...} 匹配多段。
// 方法不匹配时 ServeMux 自动 405,不用手写。
//
// 外面套 rejectDots:ServeMux 对含 .. 的路径会先规范化再 307 重定向,
// 「穿越请求被重定向」比 404 更糟 —— 重定向到哪去本身就是一条信息。
func (h *Handler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT "+h.prefix+"/{kind}", h.servePut)
	mux.HandleFunc("GET "+h.prefix+"/{key...}", h.serveGet)
	return rejectDots(mux)
}

// rejectDots 在进入 mux 之前把含 ".." 段的请求直接 404。
// key 的形状校验(validKey)在 mux 之后,这里只挡规范化重定向这一条路。
func rejectDots(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for seg := r.URL.Path; seg != ""; {
			var part string
			if i := strings.IndexByte(seg, '/'); i >= 0 {
				part, seg = seg[:i], seg[i+1:]
			} else {
				part, seg = seg, ""
			}
			if part == ".." {
				http.NotFound(w, r)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// uploadResult 是 PUT 的响应体。url 是相对路径:客户端拼自己的域名,
// 消息内容里永远不出现部署拓扑(与冷读导出的 download_path 同一约定)。
type uploadResult struct {
	URL    string `json:"url"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	MIME   string `json:"mime"`
}

func (h *Handler) servePut(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()

	uid, ok := h.checkAuth(w, r)
	if !ok {
		return
	}
	if !h.enter(uid) {
		http.Error(w, "too many concurrent requests", http.StatusTooManyRequests)
		return
	}
	defer h.leave(uid)

	kind := r.PathValue("kind")
	switch kind {
	case "image", "file", "audio", "video":
	default:
		http.Error(w, "unknown kind", http.StatusNotFound)
		return
	}

	// 流式上传要求长度已知:PutObject 的 size 必须准确(见 archive.BlobStore
	// 的注释,传 -1 会走 multipart)。chunked 请求拿不到 Content-Length,
	// 与其收完再算,不如要求客户端明确声明 —— 客户端总是知道自己发多大。
	if r.ContentLength < 0 {
		http.Error(w, "content-length required", http.StatusLengthRequired)
		return
	}
	if r.ContentLength == 0 {
		http.Error(w, "empty body", http.StatusBadRequest)
		return
	}
	// 超限立刻拒,不收 body。没有这个预检查,超限要等 MaxBytesReader
	// 截断后才失败 —— 表现为 500(size 校验失败)而不是 413,
	// 而且几百 MB 已经进来了。
	if r.ContentLength > h.maxBytes {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}

	body := http.MaxBytesReader(w, r.Body, h.maxBytes)

	// 前 512 字节足够所有已知魔数判型(ELF 头 20B、RIFF 12B、ftyp 在
	// [4:8])。peek 出来再拼回去,body 对下游仍是一条完整的流。
	head := make([]byte, 512)
	n, err := io.ReadFull(body, head)
	if err != nil && err != io.ErrUnexpectedEOF && err != io.EOF {
		h.log.Info("read head failed", "uid", uid, "err", err)
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}
	head = head[:n]

	det := sniff(head)
	if !kindAllows(kind, det) {
		// 不 drain 剩余 body:类型都判死了,剩下的字节没有价值,
		// 让连接直接断比收完几百 MB 再拒绝好。415 语义是「我看得懂
		// 你的请求,但不接受这种内容」。
		h.log.Info("upload type rejected", "uid", uid, "kind", kind, "detected", det.ext)
		http.Error(w, "unsupported media type", http.StatusUnsupportedMediaType)
		return
	}

	key := uidPrefix(uid) + "/" + randHex(16) + "." + det.ext
	hash := sha256.New()
	src := io.MultiReader(bytes.NewReader(head), body)
	full := io.TeeReader(src, hash)

	if err := h.blob.Put(ctx, key, full, r.ContentLength); err != nil {
		if ctx.Err() != nil {
			h.log.Info("upload timeout", "uid", uid, "size", r.ContentLength)
			http.Error(w, "timeout", http.StatusGatewayTimeout)
			return
		}
		h.log.Error("upload put failed", "uid", uid, "key", key, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	res := uploadResult{
		URL:    h.prefix + "/" + key,
		Size:   r.ContentLength,
		SHA256: hex.EncodeToString(hash.Sum(nil)),
		MIME:   det.mime,
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(res)
}

func (h *Handler) serveGet(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()

	uid, ok := h.checkAuth(w, r)
	if !ok {
		return
	}
	if !h.enter(uid) {
		http.Error(w, "too many concurrent requests", http.StatusTooManyRequests)
		return
	}
	defer h.leave(uid)

	key := r.PathValue("key")
	if !validKey(key) {
		// 形状不对与不存在一律 404:区分它们等于告诉攻击者
		// 「这个路径形状是有意义的,继续猜」。
		http.Error(w, "not found", http.StatusNotFound)
		return
	}

	size, err := h.blob.Stat(ctx, key)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			h.log.Info("download not found", "uid", uid, "key", key)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		// 存储故障不能伪装成「文件不存在」:客户端会以为文件被删了。
		h.log.Error("download stat failed", "uid", uid, "key", key, "err", err)
		http.Error(w, "storage unavailable", http.StatusBadGateway)
		return
	}

	// Range 透传:视频拖动/断点续传需要 206,否则每次都全量下载。
	start, length, partial, rerr := parseRange(r.Header.Get("Range"), size)
	if rerr != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
		http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	rc, total, err := h.blob.GetRange(ctx, key, start, length)
	if err != nil {
		if errors.Is(err, ErrNotFound) || errors.Is(err, ErrRangeNotSatisfiable) {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		h.log.Error("download get failed", "uid", uid, "key", key, "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	defer func() { _ = rc.Close() }()
	if total != size {
		size = total // Stat 与 GetRange 之间对象被替换:以实际大小为准
	}

	det := sniffByKey(key)
	w.Header().Set("Content-Type", det.mime)
	// inline 而不是 attachment:图片/音视频的预期行为是客户端直接渲染。
	w.Header().Set("Content-Disposition", `inline; filename="`+baseName(key)+`"`)
	w.Header().Set("Accept-Ranges", "bytes")
	if partial {
		w.Header().Set("Content-Range",
			fmt.Sprintf("bytes %d-%d/%d", start, start+length-1, size))
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		w.WriteHeader(http.StatusOK)
	}
	if _, err := io.Copy(w, rc); err != nil {
		// 响应已开始,改不了状态码。客户端断开是常态(图片滑出屏幕);
		// 对象存储读失败才会在这里反复出现。
		h.log.Warn("download interrupted", "uid", uid, "key", key, "err", err)
	}
}

// checkAuth 校验 Bearer token 并换 uid。失败时已写响应,返回 false。
func (h *Handler) checkAuth(w http.ResponseWriter, r *http.Request) (int64, bool) {
	token := bearer(r.Header.Get("Authorization"))
	if token == "" {
		http.Error(w, "missing token", http.StatusUnauthorized)
		return 0, false
	}
	uid, err := h.auth.Authenticate(r.Context(), token)
	if err != nil {
		// 与网关同一个立场:不区分「token 不存在」和「token 被吊销」,
		// 一律 401。区分只会帮攻击者调试他们的伪造器。
		h.log.Info("auth rejected", "remote", r.RemoteAddr)
		http.Error(w, "invalid token", http.StatusUnauthorized)
		return 0, false
	}
	return uid, true
}

// enter / leave 维护 per-uid 并发计数。锁竞争在这个量级(每用户上限 4)
// 不是问题;要更细的分片时再说。
func (h *Handler) enter(uid int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.liveUID[uid] >= h.inflight {
		return false
	}
	h.liveUID[uid]++
	return true
}

func (h *Handler) leave(uid int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.liveUID[uid] <= 1 {
		delete(h.liveUID, uid)
		return
	}
	h.liveUID[uid]--
}

var keyRe = regexp.MustCompile(`^\d+/[0-9a-f]{32}\.(png|jpg|gif|webp|mp4|webm|mov|m4a|mp3|wav|ogg|flac|pdf|zip|gz|7z|rar|bin)$`)

func validKey(key string) bool { return keyRe.MatchString(key) }

func baseName(key string) string {
	if i := strings.LastIndexByte(key, '/'); i >= 0 {
		return key[i+1:]
	}
	return key
}

func uidPrefix(uid int64) string { return strconv.FormatInt(uid, 10) }

func randHex(n int) string {
	b := make([]byte, n)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func bearer(h string) string {
	const p = "Bearer "
	if len(h) > len(p) && strings.EqualFold(h[:len(p)], p) {
		return strings.TrimSpace(h[len(p):])
	}
	return ""
}
