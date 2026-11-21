#!/usr/bin/env bash
# Android 交叉编译环境(source 之后用 cargo build --target aarch64-linux-android)。
#
# NDK 装在工作区 .toolchain/android-ndk(不入库);也可用系统 NDK:
#   export ANDROID_NDK_HOME=$HOME/Library/Android/sdk/ndk/<ver>
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../../.." && pwd)"
export ANDROID_NDK_HOME="${ANDROID_NDK_HOME:-$ROOT/.toolchain/android-ndk}"
HOST_TAG="darwin-x86_64"
case "$(uname -s)" in
  Linux) HOST_TAG="linux-x86_64" ;;
esac
TOOLCHAIN="$ANDROID_NDK_HOME/toolchains/llvm/prebuilt/$HOST_TAG"
API=21
export CC_aarch64_linux_android="$TOOLCHAIN/bin/aarch64-linux-android$API-clang"
export AR_aarch64_linux_android="$TOOLCHAIN/bin/llvm-ar"
export CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="$CC_aarch64_linux_android"
echo "ANDROID_NDK_HOME=$ANDROID_NDK_HOME"
echo "linker=$CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER"
echo "下一步: rustup target add aarch64-linux-android && cargo build -p linkx-ffi --target aarch64-linux-android --release"
