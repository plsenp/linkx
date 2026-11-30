package archive

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// 导出任务的状态机。smallint 存库,与 migrations/0008 的 CHECK 对应。
//
//	PENDING → RUNNING → READY
//	              ↘ FAILED(attempts 到上限)
//
// RUNNING 的行如果 5 分钟没更新,会被当成 worker 崩溃而重新可抢 —— 所以
// 状态机里没有单独的「崩溃」状态,时间就是它的表达方式。
const (
	StatusPending int16 = 0
	StatusRunning int16 = 1
	StatusReady   int16 = 2
	StatusFailed  int16 = 3
)

// 导出方向。与 history.v1.Direction 的取值一致,但不直接用 proto 枚举:
// archive 包不该 import proto 只为两个常数,那会让存储层依赖协议层。
const (
	DirBackward int16 = 1
	DirForward  int16 = 2
)

const (
	defaultMaxMsgs = 500
	maxMaxMsgs     = 5000
	// defaultTokenTTL 是下载令牌的有效期。
	//
	// 不需要把它调到很长:过期之后客户端调 RefreshExport 重签。长时间有效
	// 的令牌一旦泄漏,窗口也长 —— 而重签的成本只是一次 UPDATE。
	defaultTokenTTL = time.Hour
	// defaultObjectTTL 是导出产物的有效期。过了这个点 GC 会删对象,
	// 任务行再留几天让客户端能看到「产物过期了,重建一个」。
	defaultObjectTTL = 24 * time.Hour
	dedupWindow      = 10 * time.Minute
	leaseTTL         = 5 * time.Minute
	maxAttempts      = 3
)

// TasksConfig 是任务表的运行参数。零值用默认(令牌 1 小时、产物 24 小时)。
type TasksConfig struct {
	TokenTTL  time.Duration
	ObjectTTL time.Duration
}

// Task 是一行导出任务。字段与 conv_msg_cold_export 一一对应。
type Task struct {
	ID              string
	ConvID          string
	UID             int64
	Direction       int16
	AnchorSeq       int64
	MaxMsgs         int32
	Status          int16
	ObjectKey       string
	Rows            int64
	Bytes           int64
	FirstSeq        int64
	LastSeq         int64
	HasMoreCold     bool
	Token           string
	TokenExpiresAt  int64
	ObjectExpiresAt int64
	Attempts        int32
	Error           string
	CreatedAt       int64
	UpdatedAt       int64
}

// Tasks 管任务表的读写。它是 history 服务(建任务、查任务、续 token)与
// Exporter(消费任务)之间的共享层 —— 两边操作同一张表,但事务边界不同:
// 建任务是一次插入,消费是一段长计算然后一次更新。
type Tasks struct {
	pool      *pgxpool.Pool
	tokenTTL  time.Duration
	objectTTL time.Duration
}

func NewTasks(pool *pgxpool.Pool, cfg TasksConfig) *Tasks {
	if cfg.TokenTTL <= 0 {
		cfg.TokenTTL = defaultTokenTTL
	}
	if cfg.ObjectTTL <= 0 {
		cfg.ObjectTTL = defaultObjectTTL
	}
	return &Tasks{pool: pool, tokenTTL: cfg.TokenTTL, objectTTL: cfg.ObjectTTL}
}

// CreateRequest 是建任务的入参。UID 由调用方从认证结果填入,不接受客户端自报。
type CreateRequest struct {
	ConvID    string
	UID       int64
	Direction int16
	AnchorSeq int64
	MaxMsgs   int32
}

var (
	ErrTaskNotFound  = errors.New("archive: export task not found")
	ErrTaskForbidden = errors.New("archive: export task uid mismatch")
	// ErrQuotaExceeded 表示该用户进行中的导出任务已达上限。
	// 导出是重 IO 操作,不设配额时一个用户可以把对象存储写满。
	ErrQuotaExceeded = errors.New("archive: too many active export tasks")
)

// maxActiveTasksPerUID 是单用户同时进行中的导出任务上限。
const maxActiveTasksPerUID = 20

// Create 建一个导出任务,或返回 10 分钟内参数完全相同的既有任务。
//
// 去重不是优化,是正确性的一部分:客户端重试、双击、断线重连都会重复调,
// 每次真建一个任务的话,一个用户能把对象存储写满,而且导出的内容一模一样。
func (t *Tasks) Create(ctx context.Context, req CreateRequest) (Task, error) {
	if req.ConvID == "" || req.UID <= 0 {
		return Task{}, errors.New("archive: conv 与 uid 必填")
	}
	if req.Direction != DirBackward && req.Direction != DirForward {
		return Task{}, fmt.Errorf("archive: 方向 %d 无效", req.Direction)
	}
	limit := req.MaxMsgs
	if limit <= 0 {
		limit = defaultMaxMsgs
	}
	if limit > maxMaxMsgs {
		limit = maxMaxMsgs
	}

	now := time.Now()
	if old, err := t.findRecent(ctx, req, limit, now.Add(-dedupWindow)); err == nil {
		return old, nil
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return Task{}, err
	}

	// 配额:进行中的任务数上限。放在去重之后 —— 重复请求会命中既有任务,
	// 不该把它们算成新的配额消耗。
	var active int
	if err := t.pool.QueryRow(ctx,
		`SELECT count(*) FROM conv_msg_cold_export WHERE uid=$1 AND status IN (0,1)`,
		req.UID).Scan(&active); err != nil {
		return Task{}, fmt.Errorf("archive: 查导出配额: %w", err)
	}
	if active >= maxActiveTasksPerUID {
		return Task{}, ErrQuotaExceeded
	}

	id, err := randomID()
	if err != nil {
		return Task{}, err
	}
	var tk Task
	// 并发创建等价任务时,唯一索引(0016)会让后到者冲突。冲突后回查
	// findRecent 拿到先建的那条 —— 这就是 TOCTOU 的收敛点。
	err = t.pool.QueryRow(ctx, `
		INSERT INTO conv_msg_cold_export
			(task_id, conv_id, uid, direction, anchor_seq, max_msgs, status, created_at, updated_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8)
		ON CONFLICT (conv_id, uid, direction, anchor_seq, max_msgs)
			WHERE status IN (0, 1) DO NOTHING
		RETURNING `+taskColumns,
		id, req.ConvID, req.UID, req.Direction, req.AnchorSeq, limit, StatusPending, now.UnixMilli(),
	).Scan(taskScan(&tk)...)
	if errors.Is(err, pgx.ErrNoRows) {
		// 冲突:另一个并发请求已经建了等价任务。
		old, ferr := t.findRecent(ctx, req, limit, now.Add(-dedupWindow))
		if ferr != nil {
			return Task{}, fmt.Errorf("archive: 回查去重任务: %w", ferr)
		}
		return old, nil
	}
	if err != nil {
		return Task{}, fmt.Errorf("archive: 建导出任务: %w", err)
	}
	return tk, nil
}

// findRecent 找去重窗口内的等价任务。
func (t *Tasks) findRecent(ctx context.Context, req CreateRequest, limit int32, since time.Time) (Task, error) {
	var tk Task
	err := t.pool.QueryRow(ctx, `
		SELECT `+taskColumns+` FROM conv_msg_cold_export
		WHERE conv_id=$1 AND uid=$2 AND direction=$3 AND anchor_seq=$4 AND max_msgs=$5
		  AND status <> $6 AND created_at > $7
		ORDER BY created_at DESC LIMIT 1`,
		req.ConvID, req.UID, req.Direction, req.AnchorSeq, limit, StatusFailed, since.UnixMilli(),
	).Scan(taskScan(&tk)...)
	if err != nil {
		return Task{}, err
	}
	return tk, nil
}

// Get 按 task_id 取任务,并校验它属于 uid。
//
// 校验归属而不是只靠 task_id 猜不到:task_id 会出现在客户端的日志、
// 崩溃报告里,把它当成能力凭证等于把别人的历史导出链接泄露出去。
func (t *Tasks) Get(ctx context.Context, taskID string, uid int64) (Task, error) {
	var tk Task
	err := t.pool.QueryRow(ctx,
		`SELECT `+taskColumns+` FROM conv_msg_cold_export WHERE task_id=$1`, taskID,
	).Scan(taskScan(&tk)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return Task{}, ErrTaskNotFound
	}
	if err != nil {
		return Task{}, err
	}
	if tk.UID != uid {
		return Task{}, ErrTaskForbidden
	}
	return tk, nil
}

// RefreshToken 给已就绪的任务重签一个下载令牌。
//
// 为什么需要:令牌 1 小时过期,而客户端可能隔了一夜才回来下载。重签比
// 「把 TTL 调长」好 —— 长时间有效的令牌一旦泄漏,窗口也长。
func (t *Tasks) RefreshToken(ctx context.Context, taskID string, uid int64) (Task, error) {
	tk, err := t.Get(ctx, taskID, uid)
	if err != nil {
		return Task{}, err
	}
	if tk.Status != StatusReady {
		return tk, nil // 还没就绪,没有令牌可签;原样返回让调用方看状态
	}
	token, err := randomID()
	if err != nil {
		return Task{}, err
	}
	now := time.Now()
	err = t.pool.QueryRow(ctx, `
		UPDATE conv_msg_cold_export
		SET token=$2, token_expires_at=$3, updated_at=$4
		WHERE task_id=$1
		RETURNING `+taskColumns,
		taskID, token, now.Add(t.tokenTTL).UnixMilli(), now.UnixMilli(),
	).Scan(taskScan(&tk)...)
	if err != nil {
		return Task{}, err
	}
	return tk, nil
}

// ReadyResult 是一次导出产生的产物描述。
//
// 空结果(rows=0,冷区确实没有数据了)是合法的:它照样进 READY,只是
// ObjectKey 为空、没有下载地址。客户端据此知道「不是失败,是真的没有了」。
type ReadyResult struct {
	ObjectKey string
	Rows      int64
	Bytes     int64
	FirstSeq  int64
	LastSeq   int64
	HasMore   bool
}

// MarkReady 把任务标成就绪,并签发下载令牌。
//
// 签发放在这里而不是 Exporter 里,是因为令牌是任务行的一列:TTL 只该有
// 一个来源,而 Exporter 的职责是「导出什么」,不是「这个任务现在算什么
// 状态」。
//
// 返回落库后的任务:调用方不该自己拼一份内存里的副本,那会和库里漂移
// (比如令牌 TTL 用的是常量还是配置,两处各写一遍迟早不一致)。
func (t *Tasks) MarkReady(ctx context.Context, taskID string, r ReadyResult) (Task, error) {
	token, err := randomID()
	if err != nil {
		return Task{}, err
	}
	now := time.Now()
	var tk Task
	err = t.pool.QueryRow(ctx, `
		UPDATE conv_msg_cold_export SET
			status=$2, object_key=$3, rows=$4, bytes=$5, first_seq=$6, last_seq=$7,
			has_more_cold=$8, token=$9, token_expires_at=$10, object_expires_at=$11,
			error='', updated_at=$12
		WHERE task_id=$1
		RETURNING `+taskColumns,
		taskID, StatusReady, r.ObjectKey, r.Rows, r.Bytes, r.FirstSeq, r.LastSeq,
		r.HasMore, token, now.Add(t.tokenTTL).UnixMilli(), now.Add(t.objectTTL).UnixMilli(),
		now.UnixMilli(),
	).Scan(taskScan(&tk)...)
	if err != nil {
		return Task{}, fmt.Errorf("archive: 标记就绪: %w", err)
	}
	return tk, nil
}

// ValidateDownload 校验下载请求,返回任务与对象 key。
//
// 令牌只证明「这张票属于这个任务」,不证明「你是谁」—— 调用方拿到返回的
// UID 之后仍要自己做一次成员校验。这两件事分开,是因为它们的失效条件
// 不同:令牌会因为超时失效,成员资格会因为退群失效。
func (t *Tasks) ValidateDownload(ctx context.Context, taskID, token string) (Task, error) {
	var tk Task
	err := t.pool.QueryRow(ctx,
		`SELECT `+taskColumns+` FROM conv_msg_cold_export WHERE task_id=$1`, taskID,
	).Scan(taskScan(&tk)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return Task{}, ErrTaskNotFound
	}
	if err != nil {
		return Task{}, err
	}
	if tk.Status != StatusReady || tk.Token == "" || tk.Token != token {
		return Task{}, ErrTaskNotFound
	}
	if time.Now().UnixMilli() > tk.TokenExpiresAt {
		return Task{}, ErrTaskNotFound
	}
	return tk, nil
}

const taskColumns = `task_id, conv_id, uid, direction, anchor_seq, max_msgs, status,
	object_key, rows, bytes, first_seq, last_seq, has_more_cold,
	token, token_expires_at, object_expires_at, attempts, error, created_at, updated_at`

func taskScan(tk *Task) []any {
	return []any{
		&tk.ID, &tk.ConvID, &tk.UID, &tk.Direction, &tk.AnchorSeq, &tk.MaxMsgs, &tk.Status,
		&tk.ObjectKey, &tk.Rows, &tk.Bytes, &tk.FirstSeq, &tk.LastSeq, &tk.HasMoreCold,
		&tk.Token, &tk.TokenExpiresAt, &tk.ObjectExpiresAt, &tk.Attempts, &tk.Error,
		&tk.CreatedAt, &tk.UpdatedAt,
	}
}

func randomID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("archive: 随机数: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}
