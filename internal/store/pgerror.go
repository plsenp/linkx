package store

import (
	"errors"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"
)

// isPermanentInsertError 判断一个写库错误是否「重试也不会好」。
//
// 按 SQLSTATE class 分:
//
//	22xxx  data exception(数据异常:数值溢出、非法文本表示等)
//	23xxx  integrity constraint violation(非空/唯一/外键/检查约束)
//	       —— 单条记录的问题,重试不会变好,必须跳过(死信)
//	08xxx  连接异常、40xxx 事务回滚/死锁、53xxx 资源不足、57xxx 运维干预
//	       —— 暂时故障,退避重试
//	42xxx  schema/语法错误 —— **故意不列为永久错误**:它通常是部署事故
//	       (迁移没跑、列名漂移),跳过会让整批数据静默丢失;停摆 + 告警
//	       等人工修复再重放才是安全的方向。
//
// 非 PgError(网络错误、context 超时)一律按可重试处理:不知道就别当永久。
func isPermanentInsertError(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return strings.HasPrefix(pgErr.Code, "22") || strings.HasPrefix(pgErr.Code, "23")
}
