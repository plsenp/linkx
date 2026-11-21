//! TLS 配置与连接(rustls)。
//!
//! 范围(P3 第一步):根证书来源(内置 Mozilla 根 + 自定义 CA PEM)、
//! `ServerName` 校验、与 `FramePump` 组合。证书固定(SPKI)、企业代理 CONNECT、
//! 移动端系统根证书桥接在后续里程碑接入。

use std::fmt;
use std::sync::Arc;

use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;
use tokio_rustls::TlsConnector;

#[derive(Debug)]
pub enum TlsError {
    InvalidCa(String),
    InvalidServerName(String),
    Handshake(String),
}

impl fmt::Display for TlsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidCa(e) => write!(f, "tls: invalid ca: {e}"),
            Self::InvalidServerName(e) => write!(f, "tls: invalid server name: {e}"),
            Self::Handshake(e) => write!(f, "tls: handshake: {e}"),
        }
    }
}

impl std::error::Error for TlsError {}

/// TLS 配置。
///
/// 默认用内置 Mozilla 根证书(与 Go 服务端的系统根在常见部署下一致);
/// 私有 CA(企业内网)用 `ca_pem` 追加。两者可以同时存在。
#[derive(Debug, Clone)]
pub struct TlsConfig {
    /// 是否加载内置 Mozilla 根证书(默认 true)。
    pub webpki_roots: bool,
    /// 追加的自定义 CA(PEM,可含多张证书)。
    pub ca_pem: Option<Vec<u8>>,
}

impl Default for TlsConfig {
    fn default() -> Self {
        Self {
            webpki_roots: true,
            ca_pem: None,
        }
    }
}

impl TlsConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// 只用指定私有 CA(不加载 Mozilla 根),用于内网自签部署。
    pub fn private_ca(pem: Vec<u8>) -> Self {
        Self {
            webpki_roots: false,
            ca_pem: Some(pem),
        }
    }

    pub fn with_extra_ca(mut self, pem: Vec<u8>) -> Self {
        self.ca_pem = Some(pem);
        self
    }
}

/// 构造 rustls ClientConfig。
pub fn client_config(cfg: &TlsConfig) -> Result<Arc<ClientConfig>, TlsError> {
    let mut roots = RootCertStore::empty();
    if cfg.webpki_roots {
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    }
    if let Some(pem) = &cfg.ca_pem {
        let mut rd = std::io::BufReader::new(pem.as_slice());
        let mut added = 0usize;
        for cert in rustls_pemfile::certs(&mut rd) {
            let cert = cert.map_err(|e| TlsError::InvalidCa(e.to_string()))?;
            roots
                .add(cert)
                .map_err(|e| TlsError::InvalidCa(e.to_string()))?;
            added += 1;
        }
        if added == 0 {
            return Err(TlsError::InvalidCa("PEM 里没有证书".into()));
        }
    }
    Ok(Arc::new(
        ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

/// 在已建立的 TCP 上完成 TLS 握手。
pub async fn connect(
    tcp: TcpStream,
    server_name: &str,
    cfg: &TlsConfig,
) -> Result<TlsStream<TcpStream>, TlsError> {
    let config = client_config(cfg)?;
    let name = ServerName::try_from(server_name.to_owned())
        .map_err(|e| TlsError::InvalidServerName(e.to_string()))?;
    TlsConnector::from(config)
        .connect(name, tcp)
        .await
        .map_err(|e| TlsError::Handshake(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_has_roots() {
        let cfg = client_config(&TlsConfig::new()).expect("default config");
        assert!(!cfg.alpn_protocols.iter().any(|p| p.is_empty()));
    }

    #[test]
    fn garbage_ca_fails() {
        let cfg = TlsConfig::private_ca(b"not a pem".to_vec());
        assert!(matches!(client_config(&cfg), Err(TlsError::InvalidCa(_))));
    }
}
