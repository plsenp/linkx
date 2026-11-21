//! linkx 客户端内核(Sans-I/O)。
//!
//! 这个 crate 是**平台无关的纯逻辑**:只做线上协议的编解码与状态推演,
//! 不碰 socket、文件、线程、系统时钟。平台 I/O 由两个壳负责:
//!
//! - `linkx-native`(P3):tokio + rustls + CONNECT 代理 + SQLite;
//! - `linkx-wasm`(P5):没有 I/O,由 JS 提供 WebSocket / sessionStorage / timer。
//!
//! 可移植性由 `scripts/portability.sh` 守门:must compile for wasm32,
//! 且不得依赖 tokio/rustls/rusqlite 这类平台 crate。
//!
//! P0 只有 [`wire`](分帧)。

pub mod client;
pub mod control;
pub mod ffi;
pub mod model;
pub mod proto;
pub mod session;
pub mod sync;
pub mod wire;

pub use client::{Client, ClientCmd, ClientConfig, ClientEvent, Outcome};
pub use model::{Effect, Kind, PendingSend, Push, Record};
pub use session::{Cmd, CloseReason, Session, SessionConfig, State, TimerId};
pub use sync::Sync;
pub use wire::{Codec, CodecConfig, ConfigError, Frame, WireError, lookup_ext};
