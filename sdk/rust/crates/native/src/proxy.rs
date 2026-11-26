//! 企业 HTTP 代理:CONNECT 隧道 + Basic 认证 + no_proxy。
//!
//! 只支持 `http://` 代理(明文到代理、隧道内再 TLS);不支持 PAC/SOCKS/NTLM/
//! HTTPS 代理本身——这是与 docs/sdk.md §6.3 一致的显式范围。
//! **代理失败绝不静默直连**:调用方要么明确不走代理,要么拿错误重试。

use std::fmt;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug)]
pub enum ProxyError {
    Io(std::io::Error),
    BadUrl(String),
    Rejected { status: u16 },
    BadResponse(String),
    LeftoverBytes(usize),
}

impl fmt::Display for ProxyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "proxy io: {e}"),
            Self::BadUrl(e) => write!(f, "proxy url: {e}"),
            Self::Rejected { status } => write!(f, "proxy rejected: HTTP {status}"),
            Self::BadResponse(e) => write!(f, "proxy bad response: {e}"),
            Self::LeftoverBytes(n) => write!(f, "proxy tunnel left {n} bytes after headers"),
        }
    }
}

impl std::error::Error for ProxyError {}

impl From<std::io::Error> for ProxyError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

/// 代理配置。`proxy_url` 形如 `http://proxy.corp:8080`;`no_proxy` 是逗号分隔的
/// 直连名单(精确 host、`.suffix` 或 `host:port`;`*` 表示全部直连)。
#[derive(Debug, Clone, Default)]
pub struct ProxyConfig {
    pub proxy_url: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub no_proxy: Vec<String>,
}

impl ProxyConfig {
    pub fn new(proxy_url: impl Into<String>) -> Self {
        Self {
            proxy_url: proxy_url.into(),
            ..Default::default()
        }
    }

    pub fn with_basic(mut self, user: impl Into<String>, pass: impl Into<String>) -> Self {
        self.username = Some(user.into());
        self.password = Some(pass.into());
        self
    }

    pub fn with_no_proxy(mut self, list: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.no_proxy = list.into_iter().map(Into::into).collect();
        self
    }

    /// 目标是否应直连(命中 no_proxy)。
    pub fn should_bypass(&self, host: &str, port: u16) -> bool {
        let host = host.trim_matches(['[', ']']).to_ascii_lowercase();
        for raw in &self.no_proxy {
            let entry = raw.trim().to_ascii_lowercase();
            if entry.is_empty() {
                continue;
            }
            if entry == "*" || entry == host || entry == format!("{host}:{port}") {
                return true;
            }
            let suffix = entry.strip_prefix('.').unwrap_or(&entry);
            if host == suffix || host.ends_with(&format!(".{suffix}")) {
                return true;
            }
        }
        false
    }
}

/// 经代理建立到 `target_host:target_port` 的 TCP 隧道,返回已准备好的流。
pub async fn connect(
    proxy: &ProxyConfig,
    target_host: &str,
    target_port: u16,
) -> Result<TcpStream, ProxyError> {
    let addr = parse_proxy_addr(&proxy.proxy_url)?;
    let mut stream = TcpStream::connect(addr).await?;
    let authority = format!("{target_host}:{target_port}");
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let (Some(user), Some(pass)) = (&proxy.username, &proxy.password) {
        let token = base64(format!("{user}:{pass}").as_bytes());
        req.push_str(&format!("Proxy-Authorization: Basic {token}\r\n"));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes()).await?;
    stream.flush().await?;

    let (status, leftover) = read_connect_response(&mut stream).await?;
    if status != 200 {
        return Err(ProxyError::Rejected { status });
    }
    if leftover > 0 {
        return Err(ProxyError::LeftoverBytes(leftover));
    }
    Ok(stream)
}

fn parse_proxy_addr(url: &str) -> Result<String, ProxyError> {
    let rest = url
        .strip_prefix("http://")
        .ok_or_else(|| ProxyError::BadUrl(format!("只支持 http:// 代理, got {url}")))?;
    let rest = rest.trim_end_matches('/');
    if rest.is_empty() || !rest.contains(':') {
        return Err(ProxyError::BadUrl(format!("缺少 host:port: {url}")));
    }
    Ok(rest.to_owned())
}

/// 读 CONNECT 应答头,返回 (状态码, 头部之后多读到的字节数)。
async fn read_connect_response(stream: &mut TcpStream) -> Result<(u16, usize), ProxyError> {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        if let Some(pos) = find_headers_end(&buf) {
            let status = parse_status(&buf[..pos])?;
            let leftover = buf.len() - (pos + 4);
            return Ok((status, leftover));
        }
        if buf.len() > 16 * 1024 {
            return Err(ProxyError::BadResponse("应答头超过 16KB".into()));
        }
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(ProxyError::BadResponse("代理在应答头之前关闭连接".into()));
        }
        buf.extend_from_slice(&chunk[..n]);
    }
}

fn find_headers_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_status(head: &[u8]) -> Result<u16, ProxyError> {
    let text = String::from_utf8_lossy(head);
    let mut parts = text.lines().next().unwrap_or_default().split_whitespace();
    let _version = parts
        .next()
        .ok_or_else(|| ProxyError::BadResponse("空状态行".into()))?;
    let code = parts
        .next()
        .ok_or_else(|| ProxyError::BadResponse("缺少状态码".into()))?;
    code.parse::<u16>()
        .map_err(|_| ProxyError::BadResponse(format!("非法状态码 {code}")))
}

/// 只用于 Proxy-Authorization 的 Basic 编码,避免为 20 行代码引入依赖。
fn base64(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(TABLE[(n >> 18) as usize & 63] as char);
        out.push(TABLE[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            TABLE[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn cfg() -> ProxyConfig {
        ProxyConfig::new("http://127.0.0.1:1").with_basic("u", "p")
    }

    #[test]
    fn no_proxy_matching() {
        let c = cfg().with_no_proxy([".corp.example", "localhost", "10.0.0.5:8080"]);
        assert!(c.should_bypass("api.corp.example", 443));
        assert!(c.should_bypass("corp.example", 443)); // 后缀也匹配裸域
        assert!(c.should_bypass("localhost", 80));
        assert!(c.should_bypass("10.0.0.5", 8080));
        assert!(!c.should_bypass("10.0.0.5", 9090));
        assert!(!c.should_bypass("example.com", 443));
        assert!(cfg().with_no_proxy(["*"]).should_bypass("anything", 1));
    }

    #[tokio::test]
    async fn bad_url_rejected() {
        let c = ProxyConfig::new("socks5://p:1");
        let err = connect(&c, "t", 443).await;
        assert!(matches!(err, Err(ProxyError::BadUrl(_))));
    }

    #[tokio::test]
    async fn connect_tunnels_and_echoes() {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = lis.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut s, _) = lis.accept().await.unwrap();
            let mut req = Vec::new();
            let mut b = [0u8; 256];
            loop {
                let n = s.read(&mut b).await.unwrap();
                req.extend_from_slice(&b[..n]);
                if req.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let text = String::from_utf8_lossy(&req);
            assert!(text.starts_with("CONNECT target.example:443 HTTP/1.1"));
            assert!(text.contains("Proxy-Authorization: Basic dTpw")); // u:p
            s.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                .await
                .unwrap();
            // 隧道:把客户端写来的字节原样回显。
            let mut buf = [0u8; 5];
            let n = s.read(&mut buf).await.unwrap();
            s.write_all(&buf[..n]).await.unwrap();
        });
        let cfg = ProxyConfig::new(format!("http://{addr}")).with_basic("u", "p");
        let mut stream = connect(&cfg, "target.example", 443).await.expect("connect");
        stream.write_all(b"hello").await.unwrap();
        let mut buf = [0u8; 5];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"hello");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rejected_status_is_error() {
        let lis = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = lis.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut s, _) = lis.accept().await.unwrap();
            let mut b = [0u8; 256];
            let _ = s.read(&mut b).await;
            s.write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n")
                .await
                .unwrap();
        });
        let cfg = ProxyConfig::new(format!("http://{addr}"));
        match connect(&cfg, "target.example", 443).await {
            Err(ProxyError::Rejected { status }) => assert_eq!(status, 407),
            other => panic!("want Rejected(407), got {other:?}"),
        }
    }
}
