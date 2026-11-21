# 契约用例(P2 填充)

这里放 **L3 语义用例**,用 JSON 描述、由 Rust runner 在内存驱动上执行;
同一份用例在 native core 与 wasm core 上都要出现相同行为(native↔wasm parity)。

计划用例(v1 的 20 条 + v2 新增):

- 交付:同 conv 严格递增、gap 缓存不交付、补拉 FORWARD 后连续交付、空页退避;
- 去重:重复 seq 丢弃、乱序旧 seq 丢弃;
- 发送:cmid 重发幂等、TIMEOUT 后原样重发、断线重连后重发;
- 撤回:墓碑持久化、撤回记录占 seq、原消息不改;
- 已读:last_read 只前进;
- 顶号:收到 KICK 进终态,不重连、不再 AUTH;
- 兼容:未知 Cmd 忽略并计数、未知 Content oneof 降级;
- 本地库(仅 native):分页边界、撤回合并、完整度标记、清理后 oldest_seq、迁移失败清库。

结构(P2 定稿):

```json
{"name":"gap_buffered_not_delivered","steps":[{"in":"frame","hex":"..."},{"expect":"cursor","conv":"c1","last":10}]}
```

cases 不是语言 API 的镜像,而是**线上字节 + 状态断言**;这样 runner 可以被
任何实现复用(现在的 Rust,未来的别的绑定)。
