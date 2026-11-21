// Go 侧公共 SDK:可信后端(内部服务 / OA)调用 linkx 的封装。
//
// 只依赖 proto 模块与 grpc;不 import 服务端 internal/ 下的任何东西。
module github.com/plsenp/linkx/sdk

go 1.27.3

require (
	github.com/plsenp/linkx/proto v0.0.0-00010101000000-000000000000
	google.golang.org/grpc v1.84.0
)

require (
	golang.org/x/net v0.57.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.40.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260706201446-f0a921348800 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace github.com/plsenp/linkx/proto => ../../proto
