//! 连接入口:把 TCP / 企业代理 / TLS 组合成一条可用的字节流。
//!
//! 顺序:可选代理(CONNECT 隧道)→ 可选 TLS → `Connection`(可直接交给
//! `FramePump`)。driver 只需要调用 `open`,不需要理解代理与 TLS 的组合顺序。

use std::fmt;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio_rustls::client::TlsStream;

use crate::proxy::{self, ProxyConfig, ProxyError};
use crate::tls::{self, TlsConfig, TlsError};

#[derive(Debug)]
pub enum OpenError {
    Io(io::Error),
    Proxy(ProxyError),
    Tls(TlsError),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "net: io: {e}"),
            Self::Proxy(e) => write!(f, "net: {e}"),
            Self::Tls(e) => write!(f, "net: {e}"),
        }
    }
}

impl std::error::Error for OpenError {}

impl From<io::Error> for OpenError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<ProxyError> for OpenError {
    fn from(e: ProxyError) -> Self {
        Self::Proxy(e)
    }
}

impl From<TlsError> for OpenError {
    fn from(e: TlsError) -> Self {
        Self::Tls(e)
    }
}

/// 网络配置: TLS 为 None 表示明文(仅内网联调/测试);代理可选。
#[derive(Debug, Clone, Default)]
pub struct NetworkConfig {
    pub tls: Option<TlsConfig>,
    pub proxy: Option<ProxyConfig>,
}

/// 已建立的连接。实现 AsyncRead/AsyncWrite,可直接套 `FramePump`。
///
/// TLS 变体比 Plain 大得多,但这里刻意不 Box:TLS 是最常见的生产路径,
/// 每次读写都多一次指针跳转,而 enum 本身只在连接建立时构造一次。
#[allow(clippy::large_enum_variant)]
pub enum Connection {
    Plain(TcpStream),
    Tls(TlsStream<TcpStream>),
}

impl AsyncRead for Connection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// 建立连接:命中 no_proxy 或未配代理时直连,否则先走 CONNECT 隧道。
pub async fn open(host: &str, port: u16, cfg: &NetworkConfig) -> Result<Connection, OpenError> {
    let tcp = match &cfg.proxy {
        Some(proxy_cfg) if !proxy_cfg.should_bypass(host, port) => {
            proxy::connect(proxy_cfg, host, port).await?
        }
        _ => TcpStream::connect((host, port)).await?,
    };
    match &cfg.tls {
        Some(tls_cfg) => Ok(Connection::Tls(tls::connect(tcp, host, tls_cfg).await?)),
        None => Ok(Connection::Plain(tcp)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn plaintext_direct_roundtrip() {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = lis.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = lis.accept().await.unwrap();
            let mut buf = [0u8; 5];
            s.read_exact(&mut buf).await.unwrap();
            s.write_all(&buf).await.unwrap();
        });
        let cfg = NetworkConfig::default();
        let mut conn = open("127.0.0.1", addr.port(), &cfg).await.expect("open");
        conn.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 5];
        conn.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
    }

    #[tokio::test]
    async fn proxy_bypass_connects_direct() {
        // no_proxy=* 时不应尝试连代理(代理地址故意填不可达端口)。
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = lis.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = lis.accept().await.unwrap();
            let mut b = [0u8; 1];
            s.read_exact(&mut b).await.unwrap();
            s.write_all(&b).await.unwrap();
        });
        let cfg = NetworkConfig {
            tls: None,
            proxy: Some(ProxyConfig::new("http://127.0.0.1:1").with_no_proxy(["*"])),
        };
        let mut conn = open("127.0.0.1", addr.port(), &cfg).await.expect("open");
        conn.write_all(b"x").await.unwrap();
        let mut b = [0u8; 1];
        conn.read_exact(&mut b).await.unwrap();
        assert_eq!(&b, b"x");
    }
}
