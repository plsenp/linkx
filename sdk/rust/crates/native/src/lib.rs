//! linkx 客户端 native I/O 壳(P3)。
//!
//! 职责边界:**只做 I/O**,不含状态机。它把 socket 上的字节与 `linkx-core`
//! 的帧格式接起来,并把 `ClientCmd` 变成真实读写。TLS/企业代理/网络切换
//! 在后续里程碑接入(本文件先落可测试的 TCP 帧泵)。
//!
//! 为什么先做帧泵:它是 native 壳里唯一"容易悄悄写错"的部分(半包/粘包/
//! 多帧一次到达),先用手工构造的 tokio duplex 把语义钉死,再往上叠 TLS。

use std::fmt;

pub mod driver;
pub mod net;
pub mod proxy;
pub mod reader;
pub mod store;
pub mod tls;

use linkx_core::wire::{Codec, Frame, WireError};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Debug)]
pub enum PumpError {
    Io(std::io::Error),
    Wire(WireError),
}

impl fmt::Display for PumpError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "io: {e}"),
            Self::Wire(e) => write!(f, "wire: {e}"),
        }
    }
}

impl std::error::Error for PumpError {}

impl From<std::io::Error> for PumpError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<WireError> for PumpError {
    fn from(e: WireError) -> Self {
        Self::Wire(e)
    }
}

/// 帧泵:把字节流切成 `Frame`。
///
/// 语义:
/// - `recv` 返回 `None` 表示对端正常关闭;
/// - 半包会保留在内部缓冲,继续读;多帧一次到达时逐帧返回;
/// - 任何非 `Incomplete` 的 wire 错误都是协议错误(`Err`),调用方应关闭连接。
pub struct FramePump<R, W> {
    codec: Codec,
    read: R,
    write: W,
    inbuf: Vec<u8>,
    chunk: Vec<u8>,
}

impl<R, W> FramePump<R, W>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    pub fn new(read: R, write: W) -> Self {
        Self {
            codec: Codec::gateway(),
            read,
            write,
            inbuf: Vec::new(),
            chunk: vec![0u8; 16 * 1024],
        }
    }

    /// 读下一帧;`None` = 对端关闭。
    pub async fn recv(&mut self) -> Result<Option<Frame>, PumpError> {
        loop {
            match self.codec.decode(&self.inbuf) {
                Ok((frame, used)) => {
                    self.inbuf.drain(..used);
                    return Ok(Some(frame));
                }
                Err(WireError::Incomplete) => {}
                Err(err) => return Err(err.into()),
            }
            let n = self.read.read(&mut self.chunk).await?;
            if n == 0 {
                if self.inbuf.is_empty() {
                    return Ok(None);
                }
                // 对端读到一半就关了:半帧是协议错误,不是"正常关闭"。
                return Err(WireError::Incomplete.into());
            }
            self.inbuf.extend_from_slice(&self.chunk[..n]);
        }
    }

    /// 写一帧并 flush。
    pub async fn send(&mut self, frame: &Frame) -> Result<(), PumpError> {
        let bytes = self.codec.encode(frame)?;
        self.write.write_all(&bytes).await?;
        self.write.flush().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use linkx_core::wire::Frame;
    use tokio::io::duplex;

    #[tokio::test]
    async fn pumps_frames_both_ways() {
        // 双向 duplex:一端当客户端帧泵,一端当服务端手工读写。
        let (client_side, mut server_side) = duplex(64 * 1024);
        let (client_read, client_write) = tokio::io::split(client_side);
        let mut pump = FramePump::new(client_read, client_write);
        let codec = Codec::gateway();

        // 服务端一次写入两帧(粘包场景)。
        let a = codec.encode(&Frame::new(1, 10, b"a")).unwrap();
        let b = codec.encode(&Frame::new(3, 11, b"bb")).unwrap();
        server_side.write_all(&[a, b].concat()).await.unwrap();

        let f1 = pump.recv().await.unwrap().expect("frame 1");
        assert_eq!((f1.cmd, f1.seq, f1.payload.clone()), (1, 10, b"a".to_vec()));
        let f2 = pump.recv().await.unwrap().expect("frame 2");
        assert_eq!(
            (f2.cmd, f2.seq, f2.payload.clone()),
            (3, 11, b"bb".to_vec())
        );

        // 反向:帧泵写,服务端用自己的 Decode 解。
        pump.send(&Frame::new(5, 0, b"ping".to_vec()))
            .await
            .unwrap();
        let mut buf = vec![0u8; 64];
        let n = server_side.read(&mut buf).await.unwrap();
        let (got, used) = codec.decode(&buf[..n]).unwrap();
        assert_eq!(used, n);
        assert_eq!((got.cmd, got.payload.clone()), (5, b"ping".to_vec()));
    }

    #[tokio::test]
    async fn half_frame_is_error_on_eof() {
        let (client_side, mut server_side) = duplex(64);
        let (r, w) = tokio::io::split(client_side);
        let mut pump = FramePump::new(r, w);
        let codec = Codec::gateway();
        let full = codec.encode(&Frame::new(1, 0, b"hello")).unwrap();
        server_side.write_all(&full[..5]).await.unwrap();
        drop(server_side);
        assert!(matches!(pump.recv().await, Err(PumpError::Wire(_))));
    }

    #[tokio::test]
    async fn clean_eof_returns_none() {
        let (client_side, server_side) = duplex(64);
        let (r, w) = tokio::io::split(client_side);
        let mut pump = FramePump::new(r, w);
        drop(server_side);
        assert!(pump.recv().await.unwrap().is_none());
    }
}
