package archive

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// ErrNotFound 表示对象不存在。上层据此区分「没这个对象」和「对象存储挂了」
// —— 前者是数据状态,后者要重试。
var ErrNotFound = errors.New("archive: object not found")

// ErrRangeNotSatisfiable 表示请求的字节区间超出对象大小(HTTP 416 的语义)。
var ErrRangeNotSatisfiable = errors.New("archive: range not satisfiable")

// BlobStore 是对象存储的窄接口。
//
// 只列归档真正用到的四个动作,不追求覆盖 S3 API:接口越小,换实现时越难
// 被绑住。Presign 故意不在这里 —— 冷读走服务端代理下载,不下发签名 URL
// （理由见 docs/partitioning.md 第 7.2 节）。
type BlobStore interface {
	// Put 写一个对象。size 必须准确:传 -1 会走 multipart,对一个几 MB 的
	// 归档对象来说是纯粹的开销,而且失败后残留的分片还要另外清理。
	Put(ctx context.Context, key string, r io.Reader, size int64) error
	// Get 读一个对象。对象不存在时返回 ErrNotFound。
	Get(ctx context.Context, key string) (io.ReadCloser, error)
	// Stat 返回对象大小。校验写入完整性用。
	Stat(ctx context.Context, key string) (int64, error)
	// Delete 删一个对象。对象本来就不存在不算错 —— 调用方要的是「它没了」。
	Delete(ctx context.Context, key string) error
}

// BlobObject 是列目录返回的一项。
type BlobObject struct {
	// Key 是相对 key(不含 S3Config.Prefix),与 Put/Get 的入参同一坐标系。
	Key     string
	Size    int64
	ModTime time.Time
}

// BlobLister 是列目录能力。
//
// 单独一个接口,不并进 BlobStore:写路径(归档、导出)不需要列目录,而
// 「能把 bucket 里所有东西列出来」是一项只有 GC 该有的权限。把两者放在
// 一个接口里,任何拿到 BlobStore 的地方就顺手拿到了这个能力。
type BlobLister interface {
	// List 按 key 升序遍历 prefix 下的所有对象。fn 返回错误时中止。
	// prefix 为空表示整个 bucket。
	List(ctx context.Context, prefix string, fn func(BlobObject) error) error
}

// S3Config 是 S3 兼容存储的连接参数。
//
// 目标部署是 SeaweedFS(自带 S3 网关),用 minio-go 而不是 aws-sdk-go-v2:
// 后者会拖进 smithy-go 和 IMDS 凭据链,而这里要的只是「配置文件写明就能用」。
// 凭据放配置文件是既定选择 —— SeaweedFS 通常内网自建,密钥由部署方写入
// 只读配置;要做轮换再引外部密钥管理。
type S3Config struct {
	Endpoint  string `json:"endpoint"` // host:port,不带 scheme
	Bucket    string `json:"bucket"`
	AccessKey string `json:"access_key"`
	SecretKey string `json:"secret_key"`
	Region    string `json:"region"`
	Secure    bool   `json:"secure"`
	Prefix    string `json:"prefix"` // key 前缀,如 "v1"
}

// S3 是 BlobStore 的 minio-go 实现。
type S3 struct {
	client *minio.Client
	bucket string
	prefix string
}

var _ BlobStore = (*S3)(nil)

// NewS3 建一个客户端并确认 bucket 可用。
//
// 启动时就 BucketExists 而不是等第一次写入才失败:归档器是个后台进程,
// 配置写错了没人看日志,发现的时候往往已经停摆几天。
func NewS3(ctx context.Context, cfg S3Config) (*S3, error) {
	if cfg.Endpoint == "" || cfg.Bucket == "" {
		return nil, errors.New("archive: object_store.endpoint 与 bucket 必填")
	}
	cli, err := minio.New(cfg.Endpoint, &minio.Options{
		Creds:  credentials.NewStaticV4(cfg.AccessKey, cfg.SecretKey, ""),
		Secure: cfg.Secure,
		Region: cfg.Region,
	})
	if err != nil {
		return nil, fmt.Errorf("archive: minio client: %w", err)
	}
	ok, err := cli.BucketExists(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("archive: 检查 bucket %q: %w", cfg.Bucket, err)
	}
	if !ok {
		return nil, fmt.Errorf("archive: bucket %q 不存在", cfg.Bucket)
	}
	return &S3{client: cli, bucket: cfg.Bucket, prefix: cfg.Prefix}, nil
}

func (s *S3) key(k string) string {
	if s.prefix == "" {
		return k
	}
	return s.prefix + "/" + k
}

func (s *S3) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	_, err := s.client.PutObject(ctx, s.bucket, s.key(key), r, size,
		minio.PutObjectOptions{ContentType: "application/octet-stream"})
	if err != nil {
		return fmt.Errorf("archive: put %s: %w", key, err)
	}
	return nil
}

// Get 先 Stat 再取。
//
// minio-go 的 GetObject 是惰性的:它不会在调用时报「对象不存在」,要等第一次
// Read 才把错误吐出来。直接返回那个 *Object,调用方看到的是一个「成功的
// Get」,错误延后到解压时才暴露 —— 那时已经分不清是对象缺失还是格式坏了。
// GetRange 读对象的一段,同时返回对象总大小。
//
// media 的下载用它替代「显式 Stat + Get(内部再 Stat)」的两次往返:
// 这里一次 Stat + 一次 GET,并且只拉请求的字节区间(Range 透传),
// 视频拖动/断点续传不再退化成「每次全量下载」。
func (s *S3) GetRange(ctx context.Context, key string, start, length int64) (io.ReadCloser, int64, error) {
	size, err := s.Stat(ctx, key)
	if err != nil {
		return nil, 0, err
	}
	if start < 0 || start >= size {
		return nil, size, ErrRangeNotSatisfiable
	}
	opts := minio.GetObjectOptions{}
	if start > 0 || length > 0 {
		end := size - 1
		if length > 0 && start+length-1 < end {
			end = start + length - 1
		}
		if err := opts.SetRange(start, end); err != nil {
			return nil, size, fmt.Errorf("archive: set range %s: %w", key, err)
		}
	}
	obj, err := s.client.GetObject(ctx, s.bucket, s.key(key), opts)
	if err != nil {
		return nil, size, fmt.Errorf("archive: get %s: %w", key, err)
	}
	return obj, size, nil
}

func (s *S3) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if _, err := s.Stat(ctx, key); err != nil {
		return nil, err
	}
	obj, err := s.client.GetObject(ctx, s.bucket, s.key(key), minio.GetObjectOptions{})
	if err != nil {
		return nil, fmt.Errorf("archive: get %s: %w", key, err)
	}
	return obj, nil
}

func (s *S3) Stat(ctx context.Context, key string) (int64, error) {
	info, err := s.client.StatObject(ctx, s.bucket, s.key(key), minio.StatObjectOptions{})
	if err != nil {
		if minio.ToErrorResponse(err).Code == "NoSuchKey" {
			return 0, ErrNotFound
		}
		return 0, fmt.Errorf("archive: stat %s: %w", key, err)
	}
	return info.Size, nil
}

func (s *S3) Delete(ctx context.Context, key string) error {
	err := s.client.RemoveObject(ctx, s.bucket, s.key(key), minio.RemoveObjectOptions{})
	if err != nil {
		if minio.ToErrorResponse(err).Code == "NoSuchKey" {
			return nil
		}
		return fmt.Errorf("archive: delete %s: %w", key, err)
	}
	return nil
}

// List 实现 BlobLister。
//
// 用 Recursive 而不是自己按分隔符递归:GC 要的是「全量对象」,分层只是
// key 的命名习惯,不是遍历需要。
//
// 返回的 key 去掉自身 prefix —— 与 Get/Put 的入参保持同一坐标系,否则
// 调用方会拿 "v1/xx/yy" 去调 Delete,而 Delete 又加一次 prefix。
func (s *S3) List(ctx context.Context, prefix string, fn func(BlobObject) error) error {
	full := s.key(prefix)
	for obj := range s.client.ListObjects(ctx, s.bucket, minio.ListObjectsOptions{
		Prefix:    full,
		Recursive: true,
	}) {
		if obj.Err != nil {
			return fmt.Errorf("archive: list %s: %w", prefix, obj.Err)
		}
		key := obj.Key
		if s.prefix != "" {
			key = strings.TrimPrefix(key, s.prefix+"/")
		}
		if err := fn(BlobObject{Key: key, Size: obj.Size, ModTime: obj.LastModified}); err != nil {
			return err
		}
	}
	return nil
}
