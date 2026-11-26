#!/usr/bin/env bash
# 为 Android arm64 构建 linkx C ABI,并放进 Flutter 的 jniLibs。
#
# 前置:
#   rustup target add aarch64-linux-android
#   Android SDK(含 NDK)。脚本默认从 ANDROID_HOME 找;也可显式设 ANDROID_NDK_HOME。
#
# 用法:
#   cd sdk/flutter/linkx_demo
#   ./tool/build_android_native.sh            # release,产物约几 MB
#   ./tool/build_android_native.sh --debug    # debug,产物约 100MB
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
REPO_DIR="$(cd "$APP_DIR/../../.." && pwd)"
RUST_DIR="$REPO_DIR/sdk/rust"

PROFILE="release"
if [ "${1:-}" = "--debug" ]; then
  PROFILE="debug"
  # debug_assertions 必须保留(insecure_skip_verify 的 debug 门禁),
  # 但调试符号对真机测试没用,去掉后 .so 从 ~98MB 降到 ~11MB。
  export CARGO_PROFILE_DEV_DEBUG=0
  export CARGO_PROFILE_DEV_STRIP=debuginfo
fi

ANDROID_HOME="${ANDROID_HOME:-/opt/homebrew/share/android-commandlinetools}"
NDK="${ANDROID_NDK_HOME:-${ANDROID_NDK_ROOT:-}}"
if [ -z "$NDK" ]; then
  NDK="$(find "$ANDROID_HOME/ndk" -maxdepth 1 -mindepth 1 -type d 2>/dev/null | sort -V | tail -1)"
fi
if [ -z "$NDK" ] || [ ! -d "$NDK" ]; then
  echo "找不到 Android NDK: 设置 ANDROID_NDK_HOME / ANDROID_NDK_ROOT" >&2
  exit 1
fi

HOST_TAG="darwin-x86_64"
if [ ! -d "$NDK/toolchains/llvm/prebuilt/$HOST_TAG" ]; then
  HOST_TAG="$(ls "$NDK/toolchains/llvm/prebuilt" | head -1)"
fi
TOOLCHAIN="$NDK/toolchains/llvm/prebuilt/$HOST_TAG/bin"
API="${ANDROID_API_LEVEL:-21}"
TARGET="aarch64-linux-android"
ABI="arm64-v8a"

export ANDROID_HOME
export ANDROID_SDK_ROOT="$ANDROID_HOME"
export ANDROID_NDK_HOME="$NDK"
export ANDROID_NDK_ROOT="$NDK"
export ANDROID_NDK="$NDK"
export PATH="$TOOLCHAIN:$PATH"
export CC_aarch64_linux_android="$TOOLCHAIN/aarch64-linux-android${API}-clang"
export AR_aarch64_linux_android="$TOOLCHAIN/llvm-ar"
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$TOOLCHAIN/aarch64-linux-android${API}-clang"
export CMAKE_TOOLCHAIN_FILE="$NDK/build/cmake/android.toolchain.cmake"
export ANDROID_ABI="$ABI"
export ANDROID_PLATFORM="android-${API}"

echo "==> cargo build ($PROFILE) target=$TARGET"
if [ "$PROFILE" = "debug" ]; then
  (cd "$RUST_DIR" && cargo build -p linkx-ffi --target "$TARGET")
else
  (cd "$RUST_DIR" && cargo build -p linkx-ffi --target "$TARGET" --release)
fi

SRC="$RUST_DIR/target/$TARGET/$PROFILE/liblinkx_ffi.so"
DST="$APP_DIR/android/app/src/main/jniLibs/$ABI/liblinkx_ffi.so"
mkdir -p "$(dirname "$DST")"
cp "$SRC" "$DST"
echo "==> $DST ($(du -h "$DST" | cut -f1))"
