package profile

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// upsertBatchSize 是单条 INSERT 的最大行数。
//
// 分批不是为了性能(unnest 一条语句写几千行比几十次往返快),而是为了给
// 单条语句的内存占用一个上界,并让"一批失败"只覆盖一批:已经写完的分片
// 不回滚,重试时按 uid 覆盖,天然幂等。与 internal/store 的 insertBatchSize
// 取同一个数量级,但分开定义 —— 两张表的写入模式不同,没有共享的理由。
const upsertBatchSize = 500

// Store 是 user_profile 的 PG 实现。
//
// 手写 SQL 而不是 sqlc:这个表只有一条 upsert 和一条批量读,而 sqlc 会
// 把"加一个两行的模块"牵连到 sqlc.yaml、生成目录和 make sqlc。代价是
// 字段与迁移的一致性靠测试守 —— store_integration_test 真的执行迁移文件,
// 列改名/约束缺失会直接红。
type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// 编译期确认 *Store 满足 Service 依赖的接口。
var _ ProfileStore = (*Store)(nil)

// UpsertProfiles 批量写入/更新资料,返回实际写入的行数。
//
// 语义是**幂等覆盖**:同一批内容重放多少次,结果都一样(updated_ms 除外,
// 它记录最后一次同步时间)。业务方的同步任务失败重试时不需要任何去重。
//
// updated_ms 一律在这里填,而不采用 Profile.UpdatedMS:它是"投影最后一次
// 同步的时间",用业务方的时钟会让机器间的时间差变成资料版本乱序;而调用方
// 本来也没有理由决定这个字段(协议里它主要给客户端做缓存版本判断)。
func (s *Store) UpsertProfiles(ctx context.Context, profiles []Profile) (int, error) {
	if len(profiles) == 0 {
		return 0, nil
	}
	uniq := dedupeLast(profiles)
	now := time.Now().UnixMilli()
	written := 0
	for start := 0; start < len(uniq); start += upsertBatchSize {
		end := min(start+upsertBatchSize, len(uniq))
		n, err := s.upsertChunk(ctx, uniq[start:end], now)
		if err != nil {
			// 已写入的分片不回滚:重试整批会按 uid 覆盖,结果一致。
			return written, err
		}
		written += n
	}
	return written, nil
}

// dedupeLast 按 uid 去重,保留**最后一次**出现的值。
//
// 这不是优化,是正确性:PostgreSQL 的 INSERT ... ON CONFLICT DO UPDATE
// 不允许一条语句影响同一行两次,同一批里出现重复 uid 会直接报
// "ON CONFLICT DO UPDATE command cannot affect row a second time"。
// 而"后写覆盖"的语义下,同一批里的最后一次就是调用方的意图。
//
// 用 map 记下标而不是 map[uid]Profile 再展开,是为了输出顺序稳定(去重后
// 的顺序与第一次出现的顺序一致):顺序稳定,日志和测试才有意义。
func dedupeLast(profiles []Profile) []Profile {
	uniq := make([]Profile, 0, len(profiles))
	index := make(map[int64]int, len(profiles))
	for _, p := range profiles {
		if i, ok := index[p.UID]; ok {
			uniq[i] = p
			continue
		}
		index[p.UID] = len(uniq)
		uniq = append(uniq, p)
	}
	return uniq
}

// upsertChunk 用 unnest 把整片塞进一条语句。
//
// 不用逐条 INSERT:同步任务一批可能是几百上千行,逐条就是上千次往返,
// 网络抖动时整批重试的代价也按比例放大。
//
// DO UPDATE 而不是 DO NOTHING:改名/换头像走的就是这条路径,忽略冲突等于
// 资料永远停在第一次同步的值。SET 里不碰 uid —— 它是冲突键。
func (s *Store) upsertChunk(ctx context.Context, profiles []Profile, now int64) (int, error) {
	var (
		uids    = make([]int64, len(profiles))
		names   = make([]string, len(profiles))
		avatars = make([]string, len(profiles))
		times   = make([]int64, len(profiles))
	)
	for i, p := range profiles {
		uids[i] = p.UID
		names[i] = p.Name
		avatars[i] = p.Avatar
		times[i] = now
	}
	tag, err := s.pool.Exec(ctx, upsertProfilesSQL, uids, names, avatars, times)
	if err != nil {
		return 0, fmt.Errorf("profile: upsert %d profiles: %w", len(profiles), err)
	}
	return int(tag.RowsAffected()), nil
}

// 四个等长数组按列顺序对齐。SELECT * 依赖 unnest 的输出顺序与参数顺序
// 一致 —— 这是 PostgreSQL 的保证(与 internal/store 的 insertMsgSQL 同一写法),
// 但列定义改动时必须同步改这里。
const upsertProfilesSQL = `
INSERT INTO user_profile (uid, name, avatar, updated_ms)
SELECT * FROM unnest($1::bigint[], $2::text[], $3::text[], $4::bigint[])
ON CONFLICT (uid) DO UPDATE
SET name = EXCLUDED.name, avatar = EXCLUDED.avatar, updated_ms = EXCLUDED.updated_ms`

// BatchGetProfiles 批量取资料。未知 uid 不出现在结果里。
//
// 一次最多 MaxBatchGetUIDs 个 uid,超出**截断**而不是报错:读路径由客户端
// 渲染驱动,多传几个不该让整次查询失败。截断保留前 N 个 —— 调用方按顺序
// 分批传,保留前缀才能保证翻页不漏。返回顺序按 uid 升序,与请求顺序无关:
// 固定顺序让调用方(和测试)不必依赖查询计划。
func (s *Store) BatchGetProfiles(ctx context.Context, uids []int64) ([]Profile, error) {
	if len(uids) == 0 {
		return nil, nil
	}
	if len(uids) > MaxBatchGetUIDs {
		uids = uids[:MaxBatchGetUIDs]
	}
	rows, err := s.pool.Query(ctx, batchGetProfilesSQL, uids)
	if err != nil {
		return nil, fmt.Errorf("profile: batch get %d uids: %w", len(uids), err)
	}
	defer rows.Close()

	out := make([]Profile, 0, len(uids))
	for rows.Next() {
		var p Profile
		if err := rows.Scan(&p.UID, &p.Name, &p.Avatar, &p.UpdatedMS); err != nil {
			return nil, fmt.Errorf("profile: scan: %w", err)
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("profile: batch get: %w", err)
	}
	return out, nil
}

// ANY($1::bigint[]) 对重复 uid 只返回一行,不需要额外去重。
const batchGetProfilesSQL = `
SELECT uid, name, avatar, updated_ms
FROM user_profile
WHERE uid = ANY($1::bigint[])
ORDER BY uid`
