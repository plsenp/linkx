#!/usr/bin/env bash
# 从已构建的 cdylib 生成 Kotlin/Swift 绑定(UniFFI 库模式)。
# 前置:rustup target 与 NDK/Xcode 只在"编译产物"需要;生成绑定本身只要 host cdylib。
set -euo pipefail
cd "$(dirname "$0")/.."
cargo build -p linkx-ffi
LIB=target/debug/liblinkx_ffi.dylib
[ "$(uname)" = "Linux" ] && LIB=target/debug/liblinkx_ffi.so
mkdir -p bindings/kotlin bindings/swift
cargo run -q -p linkx-ffi --bin uniffi-bindgen -- generate --library "$LIB" --language kotlin --out-dir bindings/kotlin
cargo run -q -p linkx-ffi --bin uniffi-bindgen -- generate --library "$LIB" --language swift --out-dir bindings/swift
echo "generated under bindings/{kotlin,swift}"
