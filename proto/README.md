# proto

**服务端线上协议**（客户端 ↔ 网关、服务间 gRPC）的来源,用
[buf](https://buf.build) 管理。`.pb.go` **就地生成**在同目录,一并入库——
构建与运行不依赖 buf 或 protoc;CI 会重跑生成器做一致性检查。

SDK 的宿主 ↔ 内核控制协议不在这里,在独立 module
[`sdk/proto`](../sdk/proto/)；两者不要混用。

## 目录

```
proto/
  buf.yaml                    模块根、lint 与 breaking 规则
  buf.gen.yaml                生成配置
  linkx/
    gateway/v1/               客户端 ↔ 网关的线上协议(帧 payload)
    ingress/v1/               网关 ↔ ingress 的写入口 + 卡片/撤回
    conv/v1/                  会话管理接口 + 会话事件消息
    history/v1/               历史分页 + 冷读导出
    read/v1/                  已读位置与会话列表
    profile/v1/               用户资料投影
    admin/v1/                 只读管理查询
    auth/v1/                  认证服务契约
    msg/v1/                   消息内容(Content/Card/Revoke/CardUpdate)
    offline/v1/               离线触达事件
```

按域拆文件不是「一个服务一个 proto」的教条,而是变更节奏不同:
`gateway.proto` 一改就要求客户端升级,`conv.proto` 主要影响内部调用方。
放进同一个文件会让每次加个管理接口都触发客户端的兼容性检查。

`conv.proto` 里除了 RPC,还有 `ConvEvent` —— 它不是 RPC 参数,而是被
relay 投进 raw 的消息体。`msg/v1` 里则是 `Content` / `Revoke` /
`CardUpdate` 这些流内消息体;它们与 RPC 分开,因为会被归档和 SDK 解码。

路径刻意做成 `<org>/<service>/<version>` 的形状:以后要把 proto 拆到独立仓库
或推到 buf.build registry 时,目录结构可以直接对应,不用重排。

`buf.yaml` 的 `modules.path: .` 表示本目录就是模块根,所以 proto 文件的路径
必须与 package 对应(`linkx.gateway.v1` → `linkx/gateway/v1/`)。buf lint 的
`PACKAGE_DIRECTORY_MATCH` 会替我们守住这一点。

## 生成

```bash
make proto
```

等价于:

```bash
cd proto && buf lint && buf generate
```

`buf.gen.yaml` 的 `out: .` 相对本目录,所以 `.pb.go` 与 `.proto` 同目录;
`paths=source_relative` 保留 `linkx/gateway/v1/` 结构,与 `go_package` 的
module 路径拼起来就是 import path:

```
github.com/plsenp/linkx/proto/linkx/gateway/v1
```

需要 `buf` 与 `protoc-gen-go`(本仓库用 buf 1.71.0 / protoc-gen-go v1.36.12 验证)。

## 迁移到独立仓库

`.proto` + `buf.yaml` + `buf.gen.yaml` 是自包含的,整体搬走即可。要改的只有两处:
`buf.gen.yaml` 的 `out` 和 proto 里的 `go_package`;调用方的 import 跟着换。
`.pb.go` 不用带过去,新仓库重新生成。

## 为什么用 buf 而不是直接 protoc

- buf 内置 protobuf 解析器,不依赖本地 protoc 版本,同事之间生成结果一致。
  (生成文件头里的 `protoc (unknown)` 就是这个原因。)
- `buf lint` 跑 STANDARD 规则集:包名与目录匹配、枚举值必须带枚举名前缀、
  零值必须叫 `*_UNSPECIFIED`。这些约束在 review 时很难靠人眼守住。
- `buf breaking --against '.git#branch=main'` 能拦住"删字段 / 改字段号"这类
  线上事故。目前还没接进流水线,加 CI 时补上。

## 改协议时的规矩

- **枚举数值不可改、不可复用。** 删掉的命令留空号,不要挪给新命令。
- 新增命令只能追加,且客户端必须忽略不认识的 Cmd(否则每次加功能都强制升级)。
- 字段只加不删;要废弃就标记 `[deprecated = true]` 并保留编号。
- 改了 `.proto` 必须重跑 `make proto` 并提交生成物,否则代码和协议会漂移。

## 独立 Go module

`proto/` 现在是独立 module(`github.com/plsenp/linkx/proto`),只依赖
protobuf/grpc。为什么:外部消费方(OA、业务服务、SDK 的 Go 侧)不应被主模块的
服务端依赖(pgx/kafka/minio/gwx)拖进来;主模块通过 `go.mod` 的
`replace github.com/plsenp/linkx/proto => ./proto` 引用本地目录。

`proto/` 是独立 module,可以单独构建。仓库里没有 `go.work`;如果父目录有
workspace 且不希望它介入,用 `GOWORK=off`(`buf` 不受影响):

```sh
cd proto && GOWORK=off go build ./...
```

