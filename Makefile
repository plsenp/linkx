.PHONY: proto test build bench

PROTO_FILES := $(shell find proto -name '*.proto')

# 生成物入库:构建与 CI 不依赖 protoc。
proto:
	@command -v protoc >/dev/null || { echo "protoc not found"; exit 1; }
	@command -v protoc-gen-go >/dev/null || { echo "protoc-gen-go not found"; exit 1; }
	@for f in $(PROTO_FILES); do mkdir -p gen/$$(dirname $$f | sed 's|^proto/||'); done
	protoc -I proto --go_out=gen --go_opt=paths=source_relative $(PROTO_FILES)
	@echo "generated: $$(find gen -name '*.pb.go' | tr '\n' ' ')"

test:
	go test -race ./...

build:
	go build ./...

bench:
	go test -bench . -benchmem -run '^$$' ./gateway/
