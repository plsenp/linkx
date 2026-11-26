//! UniFFI 绑定:把控制协议的两个字节函数暴露给 Kotlin/Swift。
//!
//! 对外 API 刻意只有:
//!   - `LinkxClient(host, port, device)`(P3 先用明文;TLS/代理配置后续加);
//!   - `post(request_bytes)`:宿主请求;
//!   - `poll() -> [reply_bytes]`:取走内核回复。
//!
//! 业务模型不重复定义:Request/Reply 已经是 protobuf 字节协议,绑定层只搬字节。

use std::sync::Arc;

use linkx_core::client::ClientConfig;
use linkx_core::control::{Reply, Request};
use linkx_native::driver::Driver;
use linkx_native::net::NetworkConfig;
use linkx_native::proxy::ProxyConfig;
use linkx_native::tls::TlsConfig;

// C ABI(Dart FFI / cgo)。手写导出与头文件,不经过 UniFFI 的命名/类型系统。
pub mod c_abi;

uniffi::setup_scaffolding!();

/// TLS 配置。`webpki_roots=true` 用内置 Mozilla 根;私有 CA 用 `ca_pem` 追加。
#[derive(uniffi::Record)]
pub struct TlsOptions {
    pub webpki_roots: bool,
    pub ca_pem: Option<Vec<u8>>,
}

/// 企业代理配置(HTTP CONNECT + Basic);`no_proxy` 命中时直连。
#[derive(uniffi::Record)]
pub struct ProxyOptions {
    pub url: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub no_proxy: Vec<String>,
}

/// 网络配置:`tls=None` 表示明文(仅内网联调);`proxy=None` 表示直连。
#[derive(uniffi::Record)]
pub struct NetworkOptions {
    pub tls: Option<TlsOptions>,
    pub proxy: Option<ProxyOptions>,
}

impl NetworkOptions {
    fn into_native(self) -> NetworkConfig {
        NetworkConfig {
            tls: self.tls.map(|t| TlsConfig {
                webpki_roots: t.webpki_roots,
                ca_pem: t.ca_pem,
                // UniFFI 的既有 Record 不新增字段(生成产物仍在仓库里);
                // 需要跳过校验时走 C ABI 的 JSON 配置。
                insecure_skip_verify: false,
            }),
            proxy: self.proxy.map(|p| ProxyConfig {
                proxy_url: p.url,
                username: p.username,
                password: p.password,
                no_proxy: p.no_proxy,
            }),
        }
    }
}

#[derive(uniffi::Object)]
pub struct LinkxClient {
    // Driver 持有 std mpsc::Receiver(非 Sync);用 Mutex 包一层满足 UniFFI 的
    // Send + Sync 要求,也把 post/poll 串行化(宿主本就应单线程调用)。
    driver: std::sync::Mutex<Driver>,
}

impl LinkxClient {
    /// 带本地消息库的构造。`store_path` 是 SQLite 文件路径;None 表示不落库
    /// (StoreCmd 会转交给宿主,由宿主自己实现存储)。
    ///
    /// 刻意不放进 `#[uniffi::export]` 的 impl 块:见 `with_network` 的注释。
    pub fn with_store(
        host: String,
        port: u16,
        device: String,
        network: Option<NetworkOptions>,
        store_path: Option<String>,
    ) -> Arc<Self> {
        let cfg = ClientConfig {
            device,
            ..ClientConfig::default()
        };
        let net = network.map(NetworkOptions::into_native).unwrap_or_default();
        Arc::new(Self {
            driver: std::sync::Mutex::new(Driver::spawn(host, port, cfg, net, store_path)),
        })
    }
}

#[uniffi::export]
impl LinkxClient {
    /// 直连明文(内网联调/测试);TLS/代理请用 `with_network`。
    #[uniffi::constructor]
    pub fn new(host: String, port: u16, device: String) -> Arc<Self> {
        Self::with_network(host, port, device, None)
    }

    /// 带网络配置的构造:可选 TLS(内置根/私有 CA)与企业代理。
    ///
    /// 本地消息库不在这里开:UniFFI 的生成物已入库,改构造签名会把绑定
    /// 一起拖下水。需要本地库的宿主走 C ABI 的 `linkx_client_new_with_config`
    /// (JSON 里带 `store.path`)。
    #[uniffi::constructor]
    pub fn with_network(
        host: String,
        port: u16,
        device: String,
        network: Option<NetworkOptions>,
    ) -> Arc<Self> {
        Self::with_store(host, port, device, network, None)
    }

    /// 提交一条 Request(protobuf 字节);无法解码时忽略并记一条错误回复。
    pub fn post(&self, request: Vec<u8>) {
        match Request::decode(&request) {
            Ok(req) => {
                let _ = self.driver.lock().expect("driver lock").post(req);
            }
            Err(err) => {
                // 保持旧行为:解码失败时用一个空 token 的 ProvideToken 占位,
                // 不把非法字节交给状态机。调用方应优先使用 C ABI 的明确错误码。
                let _ = self
                    .driver
                    .lock()
                    .expect("driver lock")
                    .post(Request::ProvideToken {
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
