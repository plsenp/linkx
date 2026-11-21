#!/usr/bin/env bash
# core 的可移植性守门。CI 必须跑;本地改 core 后也跑一遍。
#
# 1. core 必须能编到 wasm32——这是"没有偷偷依赖平台 I/O"的机器化证明;
# 2. core 的依赖树里不得出现 I/O / 运行时 crate;
# 3. core 源码不得出现 socket / fs / thread / 系统时钟符号
#    (wasm32-unknown-unknown 上这些要么编不过,要么运行期 panic)。
set -euo pipefail
cd "$(dirname "$0")/.."

echo "==> cargo check linkx-core for wasm32-unknown-unknown"
cargo check -q -p linkx-core --target wasm32-unknown-unknown --no-default-features

echo "==> 依赖白名单检查"
if cargo tree -p linkx-core -e normal | grep -Eq 'tokio|rustls|rusqlite|sqlx|tungstenite|wasm-bindgen'; then
	echo "linkx-core 出现平台依赖,违反 Sans-I/O 约束" >&2
	exit 1
fi

echo "==> 源码符号检查"
if grep -RnE 'std::net|std::fs|std::thread|Instant::now|SystemTime::now|thread_rng|tokio::' crates/core/src; then
	echo "linkx-core 出现平台 I/O/时钟/运行时符号" >&2
	exit 1
fi

echo "portability checks passed"
