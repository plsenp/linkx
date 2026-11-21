//! 契约用例 runner(占位)。
//!
//! P2 起:读取 `sdk/spec/conformance/*.json`,用内存驱动 Transport/Storage/Clock
//! 跑 L3 场景(缺口、乱序、重发、墓碑、顶号),并作为 native↔wasm parity
//! 的共用执行器。
//!
//! P0 只验证 workspace 与 core 可以被依赖;真正的 runner 在 P2 实现。

pub use linkx_core;

/// 契约用例目录(相对 workspace 根)。
pub const SPEC_DIR: &str = "../../spec";
