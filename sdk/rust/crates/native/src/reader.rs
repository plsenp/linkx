//! socket 读任务:把原始字节回灌成 `Request::SocketData`,EOF/错误回灌
//! `Request::SocketClosed`。
//!
//! driver 与业务循环共用同一个 `Client` 线程,所以读任务不直接碰 `Client`,
//! 只往 channel 里塞事件;这保证状态机永远单线程推进。

use linkx_core::control::Request;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::sync::mpsc as tokio_mpsc;

/// 起一个读任务。返回的句柄由 driver 在关闭连接时 abort。
pub fn spawn_reader<R>(
    mut read: R,
    tx: tokio_mpsc::UnboundedSender<Request>,
) -> tokio::task::JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        let mut buf = [0u8; 16 * 1024];
        loop {
            match read.read(&mut buf).await {
                Ok(0) => {
                    let _ = tx.send(Request::SocketClosed {
                        reason: "eof".into(),
                    });
                    return;
                }
                Ok(n) => {
                    let _ = tx.send(Request::SocketData {
                        bytes: buf[..n].to_vec(),
                    });
                }
                Err(e) => {
                    let _ = tx.send(Request::SocketClosed {
                        reason: e.to_string(),
                    });
                    return;
                }
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use tokio::io::duplex;

    #[tokio::test]
    async fn forwards_bytes_then_close() {
        let (client, mut server) = duplex(1024);
        let (tx, mut rx) = tokio_mpsc::unbounded_channel();
        let handle = spawn_reader(client, tx);

        server.write_all(b"hello").await.unwrap();
        match rx.recv().await.expect("data") {
            Request::SocketData { bytes } => assert_eq!(bytes, b"hello"),
            other => panic!("want SocketData, got {other:?}"),
        }
        drop(server);
        match rx.recv().await.expect("closed") {
            Request::SocketClosed { .. } => {}
            other => panic!("want SocketClosed, got {other:?}"),
        }
        handle.await.unwrap();
    }
}
