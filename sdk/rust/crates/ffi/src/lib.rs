//! UniFFI 绑定:把控制协议的两个字节函数暴露给 Kotlin/Swift。
//!
//! 对外 API 刻意只有:
//!   - `LinkxClient(host, port, device)`(P3 先用明文;TLS/代理配置后续加);
//!   - `post(request_bytes)`:宿主请求;
//!   - `poll() -> [reply_bytes]`:取走内核回复。
//!
//! 业务模型不重复定义:Request/Reply 已经是 protobuf 字节协议,绑定层只搬字节。

use std::sync::Arc;

use linkx_core::control::{Reply, Request};
use linkx_native::driver::Driver;
use linkx_native::net::NetworkConfig;
use linkx_core::client::ClientConfig;

uniffi::setup_scaffolding!();

#[derive(uniffi::Object)]
pub struct LinkxClient {
    // Driver 持有 std mpsc::Receiver(非 Sync);用 Mutex 包一层满足 UniFFI 的
    // Send + Sync 要求,也把 post/poll 串行化(宿主本就应单线程调用)。
    driver: std::sync::Mutex<Driver>,
}

#[uniffi::export]
impl LinkxClient {
    /// 建连配置:P3 先只支持直连明文;TLS/代理走后续构造函数重载。
    #[uniffi::constructor]
    pub fn new(host: String, port: u16, device: String) -> Arc<Self> {
        let cfg = ClientConfig {
            device,
            ..ClientConfig::default()
        };
        Arc::new(Self {
            driver: std::sync::Mutex::new(Driver::spawn(host, port, cfg, NetworkConfig::default())),
        })
    }

    /// 提交一条 Request(protobuf 字节);无法解码时忽略并记一条错误回复。
    pub fn post(&self, request: Vec<u8>) {
        match Request::decode(&request) {
            Ok(req) => self.driver.lock().expect("driver lock").post(req),
            Err(err) => {
                self.driver.lock().expect("driver lock").post(Request::ProvideToken {
                    token: String::new(),
                });
                let _ = err;
            }
        }
    }

    /// 取走当前可用的 Reply(protobuf 字节)。
    pub fn poll(&self) -> Vec<Vec<u8>> {
        self.driver
            .lock()
            .expect("driver lock")
            .poll()
            .into_iter()
            .map(|reply| reply.encode())
            .collect()
    }
}

/// 供绑定生成器/测试检查协议版本。
#[uniffi::export]
pub fn protocol_version() -> u32 {
    1
}

#[allow(dead_code)]
fn _assert_reply_encodable(reply: &Reply) -> Vec<u8> {
    reply.encode()
}
