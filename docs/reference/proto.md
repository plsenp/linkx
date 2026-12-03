---
id: proto
title: 协议定义与生成
type: reference
status: active
area: proto
owners: shen
updated: 2026-12-04
review_after: 2027-03-01
related: gateway-protocol, sdk-protocol
---

# 协议定义与生成

> TL;DR:`proto/` 是服务端线上协议的唯一来源(客户端↔网关 + 服务间 gRPC),
> 用 buf 管理,`.pb.go` 就地生成并入库;SDK 的宿主↔内核协议在 `sdk/proto`。
> 适用:改协议/接协议的人 ｜ 负责人:shen ｜ 最后核对:2026-12-04

## 结论

- **一个来源**:`proto/` 用 buf 管理,`.pb.go` 与 `.proto` 同目录、一并入库;
  构建与运行不依赖 buf/protoc,CI 重跑生成器做一致性检查。
- **两套协议不要混用**:`proto/` 是服务端线上协议;宿主↔内核的 `linkx.sdk.v1`
  在独立 module `sdk/proto`,见 [`sdk/protocol.md`](sdk/protocol.md)。
- **按域拆文件**,不是"一个服务一个 proto":变更节奏不同,`gateway.proto` 一改
  要求客户端升级,`conv.proto` 主要影响内部调用方。
- **兼容规则**:枚举数值不可改/不可复用,命令只追加,字段只加不删,废弃标
  `[deprecated = true]` 并保留编号;改 `.proto` 必须重跑 `make proto` 并提交生成物。
- `proto/` 是独立 Go module,只依赖 protobuf/grpc,外部消费方不被主模块的服务端
  依赖拖进来。

## 细节与证据

### 目录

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

为什么这样拆:

- `conv.proto` 里除了 RPC,还有 `ConvEvent`——它不是 RPC 参数,而是被 relay
  投进 raw 的消息体;
- `msg/v1` 是 `Content` / `Revoke` / `CardUpdate` 这些流内消息体,会被归档和 SDK
  解码,因此与 RPC 分开;
- 路径刻意做成 `<org>/<service>/<version>`:以后把 proto 拆到独立仓库或推到
  buf.build registry 时可直接对应,不用重排。

`buf.yaml` 的 `modules.path: .` 表示本目录就是模块根,proto 文件路径必须与 package
对应(`linkx.gateway.v1` → `linkx/gateway/v1/`),buf lint 的
`PACKAGE_DIRECTORY_MATCH` 会守住。

### 生成

```bash
make proto
```

等价于:

```bash
cd proto && buf lint && buf generate
```

`buf.gen.yaml` 的 `out: .` 相对本目录,所以 `.pb.go` 与 `.proto` 同目录;
`paths=source_relative` 保留 `linkx/gateway/v1/` 结构,与 `go_package` 的 module
路径拼起来就是 import path:

```
github.com/plsenp/linkx/proto/linkx/gateway/v1
```

需要 `buf` 与 `protoc-gen-go`(仓库用 buf 1.71.0 / protoc-gen-go v1.36.12 验证)。

### 独立 Go module

`proto/` 是独立 module(`github.com/plsenp/linkx/proto`),只依赖 protobuf/grpc。
主模块通过 `go.mod` 的 `replace github.com/plsenp/linkx/proto => ./proto` 引用本地
目录。仓库里没有 `go.work`;父目录有 workspace 且不希望它介入时用 `GOWORK=off`:

```sh
cd proto && GOWORK=off go build ./...
```

### 为什么用 buf 而不是直接 protoc

- buf 内置 protobuf 解析器,不依赖本地 protoc 版本,同事之间生成结果一致
  (生成文件头里的 `protoc (unknown)` 就是这个原因)。
- `buf lint` 跑 STANDARD 规则集:包名与目录匹配、枚举值带枚举名前缀、零值叫
  `*_UNSPECIFIED`。这些约束 review 时很难靠人眼守住。
- `buf breaking --against '.git#branch=main'` 能拦住"删字段/改字段号"这类线上事故;
  **目前还没接进流水线**,加 CI 时补上。

### 改协议时的规矩

1. **枚举数值不可改、不可复用。** 删掉的命令留空号,不要挪给新命令。
2. 新增命令只能追加;客户端必须忽略不认识的 Cmd,否则每次加功能都强制升级。
3. 字段只加不删;要废弃就标记 `[deprecated = true]` 并保留编号。
4. 改了 `.proto` 必须重跑 `make proto` 并提交生成物,否则代码和协议会漂移。
5. 卡片类追加遵循同一规则:`Card` 的 `schema/payload/card_id` 已存在,
   `revision=9` 尚未占用;`CardAction` 已有 `action=3` / `payload=4`,不要改成别的
   语义。详见 [`../plans/2026-12-oa-phase2.md`](../plans/2026-12-oa-phase2.md)。

### 迁移到独立仓库

`.proto` + `buf.yaml` + `buf.gen.yaml` 是自包含的,整体搬走即可。要改的只有两处:
`buf.gen.yaml` 的 `out` 和 proto 里的 `go_package`;调用方的 import 跟着换。
`.pb.go` 不用带过去,新仓库重新生成。

### 与 SDK 控制协议的分界

- `proto/linkx/gateway/v1` 是**线上帧 payload**,经网关传输;
- `sdk/proto/linkx/sdk/v1/client.proto` 是**宿主↔内核**的信封,只在进程/FFI 内使用;
- 客户端只生成 `msg/gateway/auth/history/read/conv` 子集,不含 `admin`;
  Admin 的 proto 与调用路径不得进入 Rust 内核。

## 怎么验证

```sh
make proto                       # buf lint + buf generate,生成物幂等
cd proto && GOWORK=off go build ./...
git diff --exit-code proto/      # CI:生成物与 .proto 一致
```

改字段号这类破坏性变更应在本地跑
`buf breaking --against '.git#branch=main'`;该检查尚未进 CI。

## 相关

- 网关线上协议与命令:[`gateway/protocol.md`](gateway/protocol.md)
- SDK 控制协议:[`sdk/protocol.md`](sdk/protocol.md)
- OA 阶段二的 proto 追加:[`../plans/2026-12-oa-phase2.md`](../plans/2026-12-oa-phase2.md)
