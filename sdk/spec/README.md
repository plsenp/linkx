# sdk/spec —— 语言无关的线上协议基准

这个目录是**服务端与所有客户端实现共用的契约数据**。它不依赖任何语言、
不参与编译,只被各实现的测试读取。

| 文件 | 内容 | 谁消费 |
|---|---|---|
| `frames.txt` | LengthField v2 黄金帧(帧头字段 + 完整线上字节) | Go 网关侧(`e2e/wire_spec_test.go`)、Rust core(`wire::tests::golden_frames_match_go`)、Web(wasm,P5) |
| `messages.txt` | protobuf 黄金消息(name + hex),8 条 gateway 消息 + 空 ping | Go(`e2e/proto_spec_test.go`)、Rust core(`tests/proto_messages.rs`) |
| `conformance/` | L3 语义用例(缺口/乱序/重发/墓碑/顶号),现有 15 条(`sync.json`) | Rust conformance runner;无线程/无网络,纯内存驱动 |

## frames.txt 格式

```
# 注释行以 # 开头
name version cmd seq ext_hex payload_hex frame_hex
```

- 字段以空白分隔,空字节用 `-` 表示;
- `version` 当前恒为 `2`;`cmd` 为十进制;`seq` 为十进制 uint32;
- `frame_hex` 是**完整线上字节**(含 4B 总长),不是 payload;
- 配置固定为网关装配:`cmd_size=1, seq_size=4, max_payload=64KB`。

生成基准用 Go 的 gwx 编解码器(即服务端实现),保证"基准 = 线上真实字节":

```sh
UPDATE_GOLDEN=1 go test ./e2e -run TestWireGoldenGenerate
go test ./e2e -run TestWireGolden            # Go 侧校验
cd sdk/rust && cargo test -p linkx-core      # Rust 侧校验
```

**改分帧逻辑前先改这里**:任何一侧编码变化都会让另一侧先红,而不是等联调。
