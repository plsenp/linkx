#!/usr/bin/env bash
#
# 本地与 CI 共用的检查入口。
#
#   ./scripts/ci.sh          # 全量(和 CI 一样)
#   ./scripts/ci.sh go       # 只跑 Go 侧(格式/生成物/构建/vet/测试/Go SDK)
#   ./scripts/ci.sh rust     # 只跑 Rust SDK(fmt/clippy/test)
#   ./scripts/ci.sh dart     # 只跑 Dart SDK(build ffi/analyze/format/test)
#
# 设计取舍:
#   - 生成物一致性(proto/sqlc)只在工作树干净时检查:本地正在改东西时
#     "生成后还有 diff" 是正常的,CI 里树是干净的,那才是真问题。
#   - 工具链缺失时打印"跳过"而不是失败:本机不一定装了 buf/sqlc/dart。
#     如果这是 CI 环境,缺失就是配置错误(CI_EXPECT_TOOLS=1 时直接失败)。
set -euo pipefail
cd "$(dirname "$0")/.."

scope="${1:-all}"
expect_tools="${CI_EXPECT_TOOLS:-0}"

step() { printf '\n== %s ==\n' "$*"; }
skip() { echo "跳过:$*"; }
need_tool() { # need_tool <命令> <安装提示>
	if command -v "$1" >/dev/null 2>&1; then return 0; fi
	if [ "$expect_tools" = 1 ]; then
		echo "缺少命令 $1:$2" >&2
		exit 1
	fi
	skip "$1 不存在($2)"
	return 1
}

want() { [ "$scope" = all ] || [ "$scope" = "$1" ]; }

# 生成物一致性:重跑生成器,要求 git 工作树没有新改动。
# 只在干净树上做(见文件头)。
gen_check() {
	local name="$1" target="$2"
	shift 2
	if [ -n "$(git status --porcelain)" ]; then
		skip "$name 生成物检查(工作树不干净)"
		return 0
	fi
	"$@"
	if [ -n "$(git status --porcelain -- $target)" ]; then
		echo "生成物过期:$name 重跑后 $target 有改动,请提交生成物" >&2
		git status --short -- "$target" >&2
		exit 1
	fi
	echo "$name 生成物与定义一致"
}

# ---------------------------------------------------------------- Go 服务端
if want go; then
	step "gofmt"
	unformatted=$(gofmt -l $(git ls-files '*.go' | grep -v '\.pb\.go' || true) || true)
	if [ -n "$unformatted" ]; then
		echo "以下文件未格式化,请跑 gofmt -w:" >&2
		echo "$unformatted" >&2
		exit 1
	fi

	step "proto 生成物一致性"
	if need_tool buf "https://buf.build/docs/installation" && need_tool protoc-gen-go "go install google.golang.org/protobuf/cmd/protoc-gen-go@latest"; then
		gen_check proto proto make proto
	fi

	step "sqlc 生成物一致性"
	if need_tool sqlc "https://docs.sqlc.dev/en/latest/overview/install.html"; then
		gen_check sqlc internal make sqlc
	fi

	step "文档一致性(目录存在 / 迁移版本号)"
	missing=0
	for d in $(grep -oE '`internal/[a-z0-9_/]+/`' README.md | tr -d '`' | sort -u); do
		if [ ! -d "$d" ]; then
			echo "README 提到不存在的目录:$d" >&2
			missing=1
		fi
	done
	[ "$missing" = 0 ] || exit 1
	latest_num=$(ls migrations/*.sql | tail -1 | sed 's/.*\///' | cut -c1-4)
	for f in docs/reference/sequencer/invariants.md docs/reference/runtime/observability.md; do
		got=$(grep -oE '0001[^0-9]+[0-9]{4}' "$f" 2>/dev/null | grep -oE '[0-9]{4}$' | tail -1)
		if [ -n "$got" ] && [ "$got" != "$latest_num" ]; then
			echo "$f 的适用版本($got)与实际最新 migration($latest_num)不一致" >&2
			exit 1
		fi
	done
	echo "文档目录与迁移版本号一致(migrations 最新 $latest_num)"

	step "文档索引与链接"
	go run ./tools/docsgen -check

	step "本地 Issue 索引与状态"
	go run ./tools/issue check

	step "skills 工具与 tools 同步"
	cmp -s tools/docsgen/main.go .agents/skills/docs-system/scripts/docsgen/main.go || {
		echo "tools/docsgen/main.go 与 skill 副本不一致;同步后重试" >&2
		exit 1
	}
	cmp -s tools/issue/main.go .agents/skills/local-issues/scripts/issue/main.go || {
		echo "tools/issue/main.go 与 skill 副本不一致;同步后重试" >&2
		exit 1
	}
	echo "skills 工具与 tools 一致"

	step "go build"
	go build ./...

	step "go vet"
	go vet ./...

	step "迁移版本治理(空库全链 + 重复执行幂等)"
	if [ -n "${PG_TEST_DSN:-}" ] && command -v psql >/dev/null 2>&1; then
		pg_base="${PG_TEST_DSN%/*}"
		admin_dsn="${pg_base}/postgres?sslmode=disable"
		mig_dsn="${pg_base}/linkx_migrate?sslmode=disable"
		psql "$admin_dsn" -v ON_ERROR_STOP=1 -q -c "DROP DATABASE IF EXISTS linkx_migrate"
		psql "$admin_dsn" -v ON_ERROR_STOP=1 -q -c "CREATE DATABASE linkx_migrate"
		./scripts/migrate.sh "$mig_dsn"
		# 第二次必须全部跳过:不幂等的迁移(如 0007 的分区子表)会在这里暴露。
		second=$(./scripts/migrate.sh "$mig_dsn")
		if ! printf '%s' "$second" | grep -q "applied=0"; then
			echo "迁移不幂等:第二次执行仍有 apply" >&2
			printf '%s\n' "$second" >&2
			exit 1
		fi
		psql "$admin_dsn" -v ON_ERROR_STOP=1 -q -c "DROP DATABASE linkx_migrate"
		echo "迁移:空库全链通过,重复执行幂等"
	else
		skip "迁移版本治理(缺 PG_TEST_DSN 或 psql)"
	fi

	step "go test(无 PG/Redis 时集成测试自动 skip)"
	go test -race -timeout 10m ./...

	step "wire 黄金帧(网关协议与 Rust 内核同一份字节基准)"
	go test ./e2e -run TestWireGolden

	step "Go 公共 SDK(独立 module)"
	( cd sdk/go && GOWORK=off go test ./... )
fi

# ---------------------------------------------------------------- Rust SDK
if want rust; then
	step "Rust SDK 格式"
	( cd sdk/rust && cargo fmt --all -- --check )

	step "Rust SDK clippy(-D warnings)"
	( cd sdk/rust && cargo clippy --workspace --all-targets -- -D warnings )

	step "Rust SDK 测试"
	( cd sdk/rust && cargo test --workspace )
fi

# ---------------------------------------------------------------- Dart / C
if want dart; then
	step "C 头文件语法检查"
	cc -std=c11 -Wall -Wextra -Werror -fsyntax-only \
		-I sdk/rust/bindings/c sdk/rust/bindings/c/compile_check.c

	if ! need_tool dart "https://dart.dev/get-dart"; then
		:
	else
		step "构建 FFI 动态库(Dart 测试依赖)"
		( cd sdk/rust && cargo build -p linkx-ffi )

		step "Dart 静态分析"
		( cd sdk/dart && dart analyze )

		step "Dart 格式"
		( cd sdk/dart && dart format --output=none --set-exit-if-changed lib test tool )

		step "Dart 测试"
		# 测试会从工作区向上找 target/debug 下的 cdylib。
		( cd sdk/dart && dart test )
	fi
fi

echo
echo "全部通过(scope=$scope)"
