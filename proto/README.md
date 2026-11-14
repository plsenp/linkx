# proto

协议定义的唯一来源,用 [buf](https://buf.build) 管理。生成物在仓库根的 `gen/`
下,一并入库——构建与 CI 不依赖 buf 或 protoc。

## 目录

```
proto/
  buf.yaml                            模块根、lint 与 breaking 规则
  buf.gen.yaml                        生成配置
  linkx/gateway/v1/gateway.proto      →  gen/linkx/gateway/v1/gateway.pb.go
```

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

`buf.gen.yaml` 里的 `out: ../gen` 相对本目录,`paths=source_relative` 保留
`linkx/gateway/v1/` 结构,与 `go_package` 的 module 路径拼起来就是完整 import path。

需要 `buf` 与 `protoc-gen-go`(本仓库用 buf 1.71.0 / protoc-gen-go v1.36.12 验证)。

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
