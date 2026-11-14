# 代码规范

从现有代码里提炼的,不是凭空定的。有异议直接改这份文件,别在 review 里口头争。

## Go

### 依赖

- 标准库优先。日志用 `log/slog`,配置用 `encoding/json`,不引 zap / viper /
  testify 这类全家桶。
- 加新依赖前先回答两个问题:标准库能不能做?已有依赖能不能做?都不能,再引。

### Benchmark

- **用 `b.Loop()` 代替 `for i := 0; i < b.N; i++`。** Go 1.24 起 `b.Loop()`
  自动处理计时器(不需要 `b.ResetTimer()`),并保证循环体不被编译器优化掉。
- **例外:测试逻辑依赖循环计数时用 `b.N`。** 比如按下标取数据、按序号构造 key、
  要断言"跑了多少次"——这些用 `b.Loop()` 会丢语义。

```go
// 好
for b.Loop() {
    _ = encode(req)
}

// 需要循环计数时不改
for i := 0; i < b.N; i++ {
    _ = encode(corpus[i%len(corpus)])
}
```

### 注释

- 解释"为什么",不解释"是什么"。
- 不变量、取舍、踩过的坑必须写下来——下一个读代码的人靠这些判断能不能改。
- 注释用中文,标识符用英文。

### 错误

- 哨兵错误用 `errors.New` 定义,跨包用 `errors.Is` 判断,不匹配字符串。
- 包装用 `%w`,保留原始错误链。

### 生成代码

- proto 由 buf 生成,**就地**输出到 `proto/` 下(`.pb.go` 与 `.proto` 同目录)。
- SQL 由 sqlc 生成到 `sequencer/adapter/pgstore/sqlcgen/`。
- 生成物全部入库,构建与 CI 不依赖 buf / protoc / sqlc。
- 改定义必须跑 `make gen` 并提交;生成目录不手改。

### 测试

- 单测跑 `-race`。
- 集成测试用环境变量开关,未配置时 `t.Skip`,保证干净机器上 `go test ./...` 可跑。
- 关键路径的用例要做反向验证:把修复去掉,测试必须失败。没验证过的绿灯不算数。

## 数据库

- **静态语句走 sqlc**(`queries/*.sql`):参数形状固定、类型可推导的都在这里。
- **参数形状无法被 sqlc 推导的走驱动**(`store.go` 里的 `tx.Exec`)。目前只有
  `unnest` 批量 upsert 一条,注释里写明了原因。
- 事务里两者共存:sqlc 的 `Queries.WithTx(tx)` 与手写 `tx.Exec` 看到同一个事务。

## Commit

- 写清"改了什么 + 为什么"。禁止 `update` / `fix` / `改一下` 这种空词。
- 一个 commit 一个逻辑单元;跨模块的顺手修改(比如全项目 gofmt)单独成 commit。
