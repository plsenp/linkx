# proto

协议定义的唯一来源。生成物在仓库根的 `gen/` 下,一并入库——构建不依赖 protoc。

## 目录

```
proto/linkx/gateway/v1/gateway.proto   →  gen/linkx/gateway/v1/gateway.pb.go
```

路径刻意做成 `<组织>/<服务>/<版本>` 的形状:以后要把 proto 拆到独立仓库或推到
buf.build registry 时,目录结构可以直接对应,不用重排。

`go_package` 已经写成完整的 module 路径,生成文件的 import path 稳定在
`github.com/plsenp/linkx/gen/linkx/gateway/v1`。

## 生成

```bash
make proto
```

等价于:

```bash
protoc -I proto \
  --go_out=gen --go_opt=paths=source_relative \
  proto/linkx/gateway/v1/gateway.proto
```

需要 `protoc` 与 `protoc-gen-go`(本仓库用 v1.36.12 验证)。

## 改协议时的规矩

- **枚举数值不可改、不可复用。** 删掉的命令留空号,不要挪给新命令。
- 新增命令只能追加,且客户端必须忽略不认识的 Cmd(否则每次加功能都强制升级)。
- 字段只加不删;要废弃就把字段标记 `[deprecated = true]` 并保留编号。
- 改了 `.proto` 必须重跑 `make proto` 并提交生成物,否则代码和协议会漂移。

## 为什么不用 buf

当前只有一个文件,`protoc` 够用。等出现跨仓库依赖或需要 breaking-change
检查时再引入 buf,配置可以直接加在本目录。
