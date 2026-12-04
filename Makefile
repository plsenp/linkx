.PHONY: proto sqlc gen test build bench ci docs docs-check check issue-new issue-list issue-close issues issue-check skills-install skills-check sdk-wire sdk-test sdk-portability sdk-go-test sdk-ffi-test sdk-ffi-build sdk-c-header sdk-dart-test sdk-flutter-test sdk-android-native sdk-android-test

# proto 用 buf 管理:buf 自带解析器,不依赖本地 protoc 的版本;
# lint 与 breaking 检查也在同一个工具里。
#
#   make proto   -> 改完 .proto 后重新生成 gen/
#   make sqlc    -> 改完 queries/*.sql 后重新生成 pgstore/sqlcgen/
#   make gen     -> 两个都跑
proto:
	@command -v buf >/dev/null || { echo "buf not found: https://buf.build/docs/installation"; exit 1; }
	@command -v protoc-gen-go >/dev/null || { echo "protoc-gen-go not found: go install google.golang.org/protobuf/cmd/protoc-gen-go@latest"; exit 1; }
	cd proto && buf lint && buf generate
	@echo "generated: $$(find proto -name '*.pb.go' | tr '\n' ' ')"

sqlc:
	@command -v sqlc >/dev/null || { echo "sqlc not found: https://docs.sqlc.dev/en/latest/overview/install.html"; exit 1; }
	sqlc generate
	@echo "generated: $$(find internal/sequencer/adapter/pgstore/sqlcgen -name '*.go' | tr '\n' ' ')"

gen: proto sqlc

test:
	go test -race ./...

# 提交前的完整检查,与 CI(.github/workflows/ci.yml)跑的是同一份脚本。
# 用法:make ci | make ci-go | make ci-rust | make ci-dart
ci:
	./scripts/ci.sh all
ci-go:
	./scripts/ci.sh go
ci-rust:
	./scripts/ci.sh rust
ci-dart:
	./scripts/ci.sh dart

build:
	go build ./...

bench:
	go test -bench . -benchmem -run '^$$' ./internal/gateway/

# 文档索引:生成 docs/INDEX.md;CI 用 docs-check 校验 frontmatter/链接/索引。
docs:
	go run ./tools/docsgen
docs-check:
	go run ./tools/docsgen -check

# ---- 本地 Issue tracker ----
# make issue-new TITLE="..." KIND=bug PRIORITY=P1 AREA=gateway SLUG=fix-gateway-retry
issue-new:
	go run ./tools/issue new -title "$(TITLE)" -kind "$(or $(KIND),task)" \
		-priority "$(or $(PRIORITY),P2)" -area "$(or $(AREA),platform)" \
		-owners "$(or $(OWNERS),shen)" -slug "$(SLUG)" -plan "$(PLAN)" -related "$(RELATED)"
issue-list:
	go run ./tools/issue list $(if $(STATUS),-status "$(STATUS)",) \
		$(if $(AREA),-area "$(AREA)",) $(if $(PRIORITY),-priority "$(PRIORITY)",) \
		$(if $(ALL),-all,)
issue-close:
	go run ./tools/issue close -id "$(ID)" -resolution "$(RESOLUTION)" \
		$(if $(filter wontfix,$(STATUS)),-wontfix,)
issues:
	go run ./tools/issue board
issue-check:
	go run ./tools/issue check

# 本地快速守门:文档 + issue 索引 + 工具测试(不依赖 gwx)。
# 产品代码测试用 make test;完整检查(race/生成物/SDK)用 make ci。
check: docs-check issue-check
	go test ./tools/...

# 把 .agents/skills 安装到全局 OpenCode skills 目录(其他项目/agent 可用)。
skills-install:
	./.agents/skills/install-global.sh
skills-check:
	@for s in docs-system local-issues dev-pipeline; do \
		diff -rq ".agents/skills/$$s" "$${OPENCODE_SKILLS_DIR:-$$HOME/.config/opencode/skills}/$$s" >/dev/null || { \
			echo "$$s 未安装或不是最新:运行 make skills-install" >&2; exit 1; \
		}; \
	done
	@echo "skills 已全局安装且与仓库一致"

# SDK 侧的校验。wire 基准是服务端(gwx codec)生成的,Rust core 与它是同一份
# 字节基准;改协议/分帧后先跑这三个。
sdk-wire:
	go test ./e2e -run TestWireGolden -v

sdk-test:
	cd sdk/rust && cargo test

sdk-portability:
	cd sdk/rust && ./scripts/portability.sh

# Go 侧 SDK 是独立 module(proto/sdk 都在 root go.work 之外),必须 GOWORK=off。
sdk-go-test:
	cd sdk/go && GOWORK=off go test ./...

# ---- C ABI / Dart / Flutter ----

# 只跑 FFI crate(含 C ABI 冒烟测试:直接在 Rust 里声明 extern "C" 调用)。
sdk-ffi-test:
	cd sdk/rust && cargo test -p linkx-ffi

# 头文件是手写的;用 C 编译器做一次独立语法/签名检查(不链接库)。
CC ?= cc
sdk-c-header:
	$(CC) -std=c11 -Wall -Wextra -Werror -fsyntax-only \
		-I sdk/rust/bindings/c sdk/rust/bindings/c/compile_check.c
	@echo "C header OK"

# Dart 测试需要先产出 cdylib/staticlib;测试会从工作区向上找 target/debug。
sdk-ffi-build:
	cd sdk/rust && cargo build -p linkx-ffi

DART ?= dart
sdk-dart-test: sdk-ffi-build
	cd sdk/dart && $(DART) test

FLUTTER ?= flutter
sdk-flutter-test:
	cd sdk/flutter/linkx_demo && $(FLUTTER) test

# Android arm64 的 C ABI 交叉编译(release;产物复制到示例的 jniLibs)。
# 前置:rustup target add aarch64-linux-android + Android NDK。
sdk-android-native:
	cd sdk/flutter/linkx_demo && ./tool/build_android_native.sh

# 真机 integration test 需要:本机 e2e 网关 + adb reverse tcp:8080 tcp:8080。
# make sdk-android-test ANDROID_DEVICE=<adb-serial>
ANDROID_DEVICE ?=
sdk-android-test:
	@test -n "$(ANDROID_DEVICE)" || { echo "请指定 ANDROID_DEVICE=\$$(adb devices | ...)"; exit 1; }
	cd sdk/flutter/linkx_demo && $(FLUTTER) test integration_test -d $(ANDROID_DEVICE)
