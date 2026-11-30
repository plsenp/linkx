#!/bin/sh
# 按文件名顺序执行 migrations/*.sql,把已应用的版本记进 schema_migrations。
#
# 幂等:重复执行只跳过已记录的版本。这是「迁移版本治理」的最小实现 ——
# 没有引入 goose/atlas 之类的依赖,只加了一张版本表和一个 runner,换来:
#   - 重跑不再撞「表已存在」(0007 的分区子表名冲突就是例子);
#   - CI 可以在空库上跑全链迁移并验证幂等;
#   - 破坏性 DDL 有地方记录「何时应用过」。
#
# 用法:
#   scripts/migrate.sh "$PG_DSN"              # 应用未执行的迁移
#   scripts/migrate.sh "$PG_DSN" --dry-run    # 只打印会执行哪些
#
# 约定:
#   - 迁移文件自己带 BEGIN/COMMIT(有事务的文件失败会整体回滚,版本不记录);
#   - 不带事务的文件必须自身幂等(0002 用 ON CONFLICT DO NOTHING);
#   - 文件名前缀是顺序,缺号(如 0005)是历史原因,不影响执行。
set -eu

dsn="${1:?用法: scripts/migrate.sh <PG_DSN> [--dry-run]}"
dry=0
if [ "${2:-}" = "--dry-run" ]; then
	dry=1
fi

dir="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)/migrations"
if [ ! -d "$dir" ]; then
	echo "migrations 目录不存在: $dir" >&2
	exit 1
fi

psql "$dsn" -v ON_ERROR_STOP=1 -q -c "
CREATE TABLE IF NOT EXISTS schema_migrations (
    version    text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
)"
psql "$dsn" -v ON_ERROR_STOP=1 -q -c "
COMMENT ON TABLE schema_migrations IS
    '已应用的迁移版本(文件名去掉 .sql);scripts/migrate.sh 按此跳过'"

applied=0
skipped=0
for f in "$dir"/*.sql; do
	v=$(basename "$f" .sql)
	if [ "$(psql "$dsn" -tAc "SELECT 1 FROM schema_migrations WHERE version = '$v'")" = "1" ]; then
		echo "skip  $v"
		skipped=$((skipped + 1))
		continue
	fi
	if [ "$dry" = "1" ]; then
		echo "apply $v (dry-run)"
		applied=$((applied + 1))
		continue
	fi
	echo "apply $v"
	psql "$dsn" -v ON_ERROR_STOP=1 -q -f "$f"
	psql "$dsn" -v ON_ERROR_STOP=1 -q -c "INSERT INTO schema_migrations (version) VALUES ('$v')"
	applied=$((applied + 1))
done

echo "migrate: applied=$applied skipped=$skipped total=$((applied + skipped))"
