// proto 是**公共契约模块**:只依赖 protobuf/grpc,没有任何服务端依赖
// (pgx / kafka / minio / gwx 都不在这里)。
//
// 外部消费方(OA、业务服务、SDK 的 Go 侧)可以直接 require 这个模块,
// 不需要跟着 linkx 主模块的依赖图走;主模块通过 replace 指向本地目录。
module github.com/plsenp/linkx/proto

go 1.27.3

require (
	google.golang.org/grpc v1.84.0
	google.golang.org/protobuf v1.36.12
)

require (
	golang.org/x/net v0.57.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.40.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260706201446-f0a921348800 // indirect
)
