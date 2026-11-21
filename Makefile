.PHONY: proto sqlc gen test build bench sdk-wire sdk-test sdk-portability sdk-go-test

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

build:
	go build ./...

bench:
	go test -bench . -benchmem -run '^$$' ./internal/gateway/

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
