//! 手写的 C ABI(Dart FFI / cgo / 任意 C 调用方)。
//!
//! 设计约束(与 `bindings/c/linkx.h` 逐条对应):
//!
//! - **handle 所有权**:`linkx_client_new*` 返回堆上的 `LinkxClient`,
//!   只能由 `linkx_client_free` 释放一次;释放后不得再使用该指针。
//! - **reply 所有权**:`linkx_client_next_reply` / `wait_reply` 成功时把一条
//!   `Reply` 的 protobuf 字节放进调用方提供的 `LinkxBuf`;buffer 由 SDK 分配,
//!   调用方用完必须调 `linkx_reply_free`。free 会把结构体清零,重复 free 安全。
//! - **线程安全**:`post` / `next_reply` / `wait_reply` 可以在多个线程上并发
//!   调用同一个 handle;内部只串行化"从 reply channel 取一条",`post` 不加锁。
//!   `linkx_client_free` 必须与该 handle 的其他调用互斥(最后一个调用)。
//! - **不 panic 穿过边界**:每个导出函数都 `catch_unwind`,失败转错误码并写
//!   thread-local last error。release 也因此保留 `panic = "unwind"`。
//!
//! 控制面仍然是 `linkx.sdk.v1.Request/Reply` 字节协议;C ABI 不重复定义业务
//! 模型,只负责搬运字节与内存所有权。

use std::any::Any;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr;
use std::slice;
use std::time::Duration;

use linkx_core::client::ClientConfig;
use linkx_core::control::{Reply, Request};
use linkx_native::driver::Driver;
use linkx_native::net::NetworkConfig;
use linkx_native::proxy::ProxyConfig;
use linkx_native::tls::TlsConfig;
use serde::Deserialize;

/// C ABI 主版本。`LinkxClientOptions`/函数签名只在不兼容变更时递增。
pub const LINKX_C_ABI_VERSION: u32 = 1;

/// 操作成功(`post`、`free` 等无返回值语义的函数)。
pub const LINKX_OK: c_int = 0;
/// `next_reply` / `wait_reply`:成功取到一条 reply。
pub const LINKX_REPLY: c_int = 1;
/// `next_reply` / `wait_reply`:当前没有 reply(超时或非阻塞轮询)。
pub const LINKX_NO_REPLY: c_int = 0;
/// 参数非法:空指针、非 UTF-8、host 为空、port=0 等。
pub const LINKX_ERR_INVALID_ARGUMENT: c_int = -1;
/// `post` 的 request 不是合法的 `linkx.sdk.v1.Request`。
pub const LINKX_ERR_INVALID_REQUEST: c_int = -2;
/// driver 已退出(例如 handle 正在释放,或内部线程异常结束)。
pub const LINKX_ERR_CLOSED: c_int = -3;
/// 导出入口捕获到 panic(已经转成错误,不穿过 FFI)。
pub const LINKX_ERR_PANIC: c_int = -4;
/// 其他内部错误。
pub const LINKX_ERR_INTERNAL: c_int = -5;

/// 由 SDK 分配的 reply 字节。`data` 非空时调用方拥有,必须 `linkx_reply_free`。
#[repr(C)]
pub struct LinkxBuf {
    pub data: *mut u8,
    pub len: usize,
    pub cap: usize,
}

impl LinkxBuf {
    const fn empty() -> Self {
        Self {
            data: ptr::null_mut(),
            len: 0,
            cap: 0,
        }
    }
}

/// C ABI 的 opaque handle。内部 `Driver` 已经可跨线程共享,handle 本身不可拷贝。
pub struct LinkxClient {
    driver: Driver,
    /// `Driver::poll_timeout` 会一次取走 channel 里所有 reply;这里保留一条
    /// 给当前调用,其余排队给后续 `next_reply`,避免"一次取多条、只返回第一条"
    /// 导致事件静默丢失。
    pending: std::sync::Mutex<VecDeque<Reply>>,
}

impl LinkxClient {
    fn new(
        host: String,
        port: u16,
        device: String,
        net: NetworkConfig,
        store_path: Option<String>,
    ) -> Self {
        let cfg = ClientConfig {
            device,
            ..ClientConfig::default()
        };
        Self {
            driver: Driver::spawn(host, port, cfg, net, store_path),
            pending: std::sync::Mutex::new(VecDeque::new()),
        }
    }

    fn post_bytes(&self, bytes: &[u8]) -> c_int {
        match Request::decode(bytes) {
            Ok(req) => {
                if self.driver.post(req) {
                    LINKX_OK
                } else {
                    set_last_error("driver channel is closed");
                    LINKX_ERR_CLOSED
                }
            }
            Err(err) => {
                set_last_error(format!("invalid Request: {err}"));
                LINKX_ERR_INVALID_REQUEST
            }
        }
    }

    /// 取一条 reply 写入 `out`。调用方保证 `out` 非空且可写;函数会覆盖其内容,
    /// 不会 free 其中原有的 buffer(契约要求调用方传入已 free/置零的结构)。
    unsafe fn take_reply(&self, timeout: Duration, out: *mut LinkxBuf) -> c_int {
        unsafe { ptr::write(out, LinkxBuf::empty()) };
        let reply = {
            // 持有 pending 锁跨 poll:同 handle 的并发 next/wait 串行化。
            // post 只走无锁 channel,不受影响。
            let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
            if pending.is_empty() {
                pending.extend(self.driver.poll_timeout(timeout));
            }
            pending.pop_front()
        };
        let Some(reply) = reply else {
            return LINKX_NO_REPLY;
        };
        let bytes = reply.encode();
        if bytes.is_empty() {
            set_last_error("internal: encoded reply is empty");
            return LINKX_ERR_INTERNAL;
        }
        let mut boxed = bytes.into_boxed_slice();
        let len = boxed.len();
        let data = boxed.as_mut_ptr();
        std::mem::forget(boxed);
        unsafe {
            ptr::write(
                out,
                LinkxBuf {
                    data,
                    len,
                    cap: len,
                },
            )
        };
        LINKX_REPLY
    }
}

thread_local! {
    /// 每个线程独立,避免并发调用互相覆盖错误信息。指针只在同一线程下一次
    /// 调用前有效(文档里写死这个生命周期)。
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::new("").expect("empty CString"));
}

fn set_last_error(msg: impl AsRef<str>) {
    let sanitized = msg.as_ref().replace('\0', " ");
    let c =
        CString::new(sanitized).unwrap_or_else(|_| CString::new("invalid error").expect("static"));
    LAST_ERROR.with(|cell| *cell.borrow_mut() = c);
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_owned()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "non-string panic payload".to_owned()
    }
}

fn guard<T>(fallback: T, f: impl FnOnce() -> T) -> T {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(value) => value,
        Err(payload) => {
            set_last_error(format!("panic in C ABI: {}", panic_message(payload)));
            fallback
        }
    }
}

fn read_cstr<'a>(ptr: *const c_char, name: &str) -> Option<&'a str> {
    if ptr.is_null() {
        set_last_error(format!("{name} is null"));
        return None;
    }
    let c = unsafe { CStr::from_ptr(ptr) };
    match c.to_str() {
        Ok(s) => Some(s),
        Err(err) => {
            set_last_error(format!("{name} is not valid UTF-8: {err}"));
            None
        }
    }
}

fn validate_host_port(host: &str, port: u16) -> bool {
    if host.is_empty() {
        set_last_error("host is empty");
        return false;
    }
    if port == 0 {
        set_last_error("port is 0");
        return false;
    }
    true
}

#[derive(Debug, Deserialize)]
struct ConfigDoc {
    host: String,
    port: u16,
    #[serde(default = "default_device")]
    device: String,
    #[serde(default)]
    tls: Option<TlsDoc>,
    #[serde(default)]
    proxy: Option<ProxyDoc>,
    /// 本地消息库。不配则不落库(StoreCmd 转交宿主)。
    #[serde(default)]
    store: Option<StoreDoc>,
}

#[derive(Debug, Deserialize)]
struct StoreDoc {
    /// SQLite 文件路径;目录不存在会自动创建。
    path: String,
}

#[derive(Debug, Deserialize)]
struct TlsDoc {
    #[serde(default = "default_true")]
    webpki_roots: bool,
    #[serde(default)]
    ca_pem: Option<String>,
    /// 仅 debug 构建可用;e2e 自签网关联调用。
    #[serde(default)]
    insecure_skip_verify: bool,
}

#[derive(Debug, Deserialize)]
struct ProxyDoc {
    url: String,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default)]
    no_proxy: Vec<String>,
}

fn default_device() -> String {
    "linkx-sdk".to_owned()
}

fn default_true() -> bool {
    true
}

fn parse_config(
    doc: ConfigDoc,
) -> Result<(String, u16, String, NetworkConfig, Option<String>), String> {
    if doc.host.is_empty() {
        return Err("host is empty".to_owned());
    }
    if doc.port == 0 {
        return Err("port is 0".to_owned());
    }
    let tls = match doc.tls {
        Some(t) => {
            if t.insecure_skip_verify && !cfg!(debug_assertions) {
                return Err("tls.insecure_skip_verify 只在 debug 构建可用".to_owned());
            }
            if !t.insecure_skip_verify
                && !t.webpki_roots
                && t.ca_pem.as_deref().is_none_or(str::is_empty)
            {
                return Err("tls.webpki_roots=false 时必须提供 tls.ca_pem".to_owned());
            }
            Some(TlsConfig {
                webpki_roots: t.webpki_roots,
                ca_pem: t.ca_pem.map(|pem| pem.into_bytes()),
                insecure_skip_verify: t.insecure_skip_verify,
            })
        }
        None => None,
    };
    let proxy = match doc.proxy {
        Some(p) => {
            if p.url.is_empty() {
                return Err("proxy.url is empty".to_owned());
            }
            Some(ProxyConfig {
                proxy_url: p.url,
                username: p.username,
                password: p.password,
                no_proxy: p.no_proxy,
            })
        }
        None => None,
    };
    let store_path = match doc.store {
        Some(s) => {
            if s.path.is_empty() {
                return Err("store.path is empty".to_owned());
            }
            Some(s.path)
        }
        None => None,
    };
    Ok((
        doc.host,
        doc.port,
        doc.device,
        NetworkConfig { tls, proxy },
        store_path,
    ))
}

/// C ABI 版本。调用方应当先检查并拒绝未知主版本。
#[unsafe(no_mangle)]
pub extern "C" fn linkx_abi_version() -> u32 {
    LINKX_C_ABI_VERSION
}

/// SDK 版本(静态字符串,调用方不得 free)。
#[unsafe(no_mangle)]
pub extern "C" fn linkx_version() -> *const c_char {
    // 编译期字面量,地址稳定;不经过 catch_unwind,因为没有可 panic 的操作。
    c"0.1.0".as_ptr()
}

/// 当前线程最近一次失败的说明(静态生命周期到下一次本线程调用)。可能为空串。
#[unsafe(no_mangle)]
pub extern "C" fn linkx_last_error() -> *const c_char {
    LAST_ERROR.with(|cell| cell.borrow().as_ptr())
}

/// 创建明文直连的 client。失败返回 NULL(原因见 `linkx_last_error`)。
#[unsafe(no_mangle)]
pub extern "C" fn linkx_client_new(
    host: *const c_char,
    port: u16,
    device: *const c_char,
) -> *mut LinkxClient {
    guard(ptr::null_mut(), || {
        let Some(host) = read_cstr(host, "host") else {
            return ptr::null_mut();
        };
        let Some(device) = read_cstr(device, "device") else {
            return ptr::null_mut();
        };
        if !validate_host_port(host, port) {
            return ptr::null_mut();
        }
        let device = if device.is_empty() {
            default_device()
        } else {
            device.to_owned()
        };
        let client = LinkxClient::new(
            host.to_owned(),
            port,
            device,
            NetworkConfig::default(),
            None,
        );
        Box::into_raw(Box::new(client))
    })
}

/// 用 JSON 配置创建 client(TLS / 企业代理)。失败返回 NULL。
///
/// JSON 形状(字段与 `bindings/c/linkx.h` 的注释一致):
/// ```json
/// {
///   "host": "gw.example.com",
///   "port": 8443,
///   "device": "pixel-8",
///   "tls": { "webpki_roots": true, "ca_pem": "-----BEGIN CERTIFICATE-----\n..." },
///   "proxy": {
///     "url": "http://proxy.corp:8080",
///     "username": "alice",
///     "password": "secret",
///     "no_proxy": ["localhost", ".internal"]
///   }
/// }
/// ```
///
/// `tls` 缺省表示明文;`proxy` 缺省表示直连。代理失败不会静默直连。
#[unsafe(no_mangle)]
pub extern "C" fn linkx_client_new_with_config(config_json: *const c_char) -> *mut LinkxClient {
    guard(ptr::null_mut(), || {
        let Some(raw) = read_cstr(config_json, "config_json") else {
            return ptr::null_mut();
        };
        let doc: ConfigDoc = match serde_json::from_str(raw) {
            Ok(doc) => doc,
            Err(err) => {
                set_last_error(format!("invalid config JSON: {err}"));
                return ptr::null_mut();
            }
        };
        let (host, port, device, net, store_path) = match parse_config(doc) {
            Ok(parts) => parts,
            Err(err) => {
                set_last_error(err);
                return ptr::null_mut();
            }
        };
        Box::into_raw(Box::new(LinkxClient::new(
            host, port, device, net, store_path,
        )))
    })
}

/// 提交一条 `linkx.sdk.v1.Request` 字节。
///
/// 返回 `LINKX_OK` 或负数错误码。request 会被立即解码并复制,调用返回后
/// 调用方可以释放自己的 buffer。
///
/// # Safety
///
/// `client` 必须是 `linkx_client_new*` 返回、尚未 free 的指针;`request` 必须
/// 指向 `request_len` 个可读字节。NULL 会返回错误码而不是解引用。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn linkx_client_post(
    client: *const LinkxClient,
    request: *const u8,
    request_len: usize,
) -> c_int {
    guard(LINKX_ERR_PANIC, || {
        if client.is_null() {
            set_last_error("client is null");
            return LINKX_ERR_INVALID_ARGUMENT;
        }
        if request.is_null() {
            set_last_error("request is null");
            return LINKX_ERR_INVALID_ARGUMENT;
        }
        if request_len > isize::MAX as usize {
            set_last_error("request_len is too large");
            return LINKX_ERR_INVALID_ARGUMENT;
        }
        let bytes = unsafe { slice::from_raw_parts(request, request_len) };
        let client = unsafe { &*client };
        client.post_bytes(bytes)
    })
}

/// 非阻塞取一条 reply:1=有,0=暂无,<0=错误。
///
/// `out` 成功时由 SDK 填好,调用方必须 `linkx_reply_free`。
///
/// # Safety
///
/// `client` 必须是有效且未释放的 handle;`out` 必须指向可写的 `LinkxBuf`。
/// 二者为 NULL 时返回错误码。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn linkx_client_next_reply(
    client: *const LinkxClient,
    out: *mut LinkxBuf,
) -> c_int {
    guard(LINKX_ERR_PANIC, || {
        if client.is_null() || out.is_null() {
            set_last_error("client or out is null");
            return LINKX_ERR_INVALID_ARGUMENT;
        }
        let client = unsafe { &*client };
        unsafe { client.take_reply(Duration::ZERO, out) }
    })
}

/// 最多等待 `timeout_ms` 毫秒取一条 reply:1=有,0=超时,<0=错误。
///
/// `timeout_ms=0` 等价于 `linkx_client_next_reply`。
///
/// # Safety
///
/// 同 `linkx_client_next_reply`:`client` 需有效,`out` 需可写。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn linkx_client_wait_reply(
    client: *const LinkxClient,
    timeout_ms: u32,
    out: *mut LinkxBuf,
) -> c_int {
    guard(LINKX_ERR_PANIC, || {
        if client.is_null() || out.is_null() {
            set_last_error("client or out is null");
            return LINKX_ERR_INVALID_ARGUMENT;
        }
        let client = unsafe { &*client };
        unsafe { client.take_reply(Duration::from_millis(timeout_ms as u64), out) }
    })
}

/// 释放 reply 字节并把结构体清零。NULL 与重复调用都安全。
///
/// # Safety
///
/// `reply` 必须是 SDK 通过 `next_reply`/`wait_reply` 填好的 `LinkxBuf`,
/// 或 NULL,或已 free 过的同一结构体(会先被清零)。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn linkx_reply_free(reply: *mut LinkxBuf) {
    guard((), || {
        if reply.is_null() {
            return;
        }
        let buf = unsafe { ptr::read(reply) };
        unsafe { ptr::write(reply, LinkxBuf::empty()) };
        if buf.data.is_null() {
            if buf.len != 0 || buf.cap != 0 {
                set_last_error("reply buffer is corrupt (null data with non-zero len/cap)");
            }
            return;
        }
        if buf.cap < buf.len {
            set_last_error("reply buffer is corrupt (cap < len)");
            return;
        }
        if buf.cap == 0 {
            set_last_error("reply buffer is corrupt (non-null data with cap=0)");
            return;
        }
        let slice = ptr::slice_from_raw_parts_mut(buf.data, buf.len);
        unsafe { drop(Box::from_raw(slice)) };
    });
}

/// 释放 handle。必须在所有其他调用结束后调用,且只能调用一次。
///
/// # Safety
///
/// `client` 必须是 `linkx_client_new*` 的返回值(或 NULL);调用后该指针
/// 立即失效,不得再传给任何函数。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn linkx_client_free(client: *mut LinkxClient) {
    guard((), || {
        if client.is_null() {
            return;
        }
        unsafe { drop(Box::from_raw(client)) };
    });
}

/// 仅供集成测试:引用所有导出符号,确保 rustc 把 `c_abi` 的对象文件链进
/// 测试二进制(否则 `#[no_mangle]` 符号不会被任何 Rust 代码引用,可能被丢弃)。
#[doc(hidden)]
pub fn force_link_for_tests() {
    let _ = linkx_abi_version as *const () as usize;
    let _ = linkx_version as *const () as usize;
    let _ = linkx_last_error as *const () as usize;
    let _ = linkx_client_new as *const () as usize;
    let _ = linkx_client_new_with_config as *const () as usize;
    let _ = linkx_client_post as *const () as usize;
    let _ = linkx_client_next_reply as *const () as usize;
    let _ = linkx_client_wait_reply as *const () as usize;
    let _ = linkx_reply_free as *const () as usize;
    let _ = linkx_client_free as *const () as usize;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_error_is_thread_local_and_survives_read() {
        set_last_error("first");
        let p = linkx_last_error();
        let text = unsafe { CStr::from_ptr(p) }.to_str().unwrap();
        assert_eq!(text, "first");
    }

    #[test]
    fn config_rejects_unknown_tls_without_ca() {
        let doc: ConfigDoc =
            serde_json::from_str(r#"{"host":"h","port":1,"tls":{"webpki_roots":false}}"#).unwrap();
        assert!(parse_config(doc).is_err());
    }

    #[test]
    fn config_builds_tls_and_proxy() {
        let doc: ConfigDoc = serde_json::from_str(
            r#"{"host":"h","port":443,"device":"d",
                "tls":{"webpki_roots":false,"ca_pem":"PEM"},
                "proxy":{"url":"http://p:8080","no_proxy":["localhost"]}}"#,
        )
        .unwrap();
        let (host, port, device, net, _store) = parse_config(doc).unwrap();
        assert_eq!((host.as_str(), port, device.as_str()), ("h", 443, "d"));
        let tls = net.tls.expect("tls");
        assert!(!tls.webpki_roots);
        assert_eq!(tls.ca_pem.as_deref(), Some(b"PEM".as_slice()));
        let proxy = net.proxy.expect("proxy");
        assert_eq!(proxy.proxy_url, "http://p:8080");
        assert_eq!(proxy.no_proxy, vec!["localhost"]);
    }
}
